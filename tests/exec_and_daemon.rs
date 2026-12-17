use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::http::StatusCode;
use axum::routing::post;
use base64::Engine;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use grandkeep_server::auth::AuthService;
use grandkeep_server::auth::tokens::{Audience, mint_token};
use grandkeep_server::bridge::BridgeState;
use grandkeep_server::bridge::pubsub_wake::PubSubWakeBus;
use grandkeep_server::config::Profile;
use grandkeep_server::dispatch::registry::NodeRegistry;
use grandkeep_server::dispatch::{DispatchRequest, Dispatcher};
use grandkeep_server::edge::shutdown::ShutdownCoordinator;
use grandkeep_server::edge::{EdgeState, build_core_router, serve};
use grandkeep_server::exec::ring_sandbox::RingSandboxExecutor;
use grandkeep_server::exec::wake_daemon::{
    DaemonState, DeterministicClassifier, LocalTransferStore, WakeDecision, WakeSleepDaemon,
};
use grandkeep_server::exec::{AuthorityClass, ExecRequest, Executor, RingLevel};
use grandkeep_server::secret::{SecretBundle, SecretString, parse_signing_keys};
use grandkeep_server::store::Store;
use grandkeep_server::store::redb_store::RedbStore;
use grandkeep_server::store::repos::{NodeRepo, ReplayRepo};
use grandkeep_server::telemetry::BuildInfo;
use grandkeep_server::util::{hex_encode, now_unix_secs};

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn make_temp_dir(prefix: &str) -> (PathBuf, TempDirGuard) {
    let dir = std::env::temp_dir().join(format!("grandkeep-{prefix}-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    (dir.clone(), TempDirGuard(dir))
}

#[tokio::test]
async fn cloud_and_vm_executor_none_forbids_local_execution() {
    let exec = Executor::None;
    let err = exec
        .execute(ExecRequest {
            command: "rustc".into(),
            args: vec!["--version".into()],
            ring: RingLevel::Worker,
            authority: AuthorityClass::Working,
            session_id: Some("s1".into()),
            rel_cwd: None,
            timeout_secs: Some(10),
            servant_token: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.status_code(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn ring_sandbox_enforces_token_allowlist_worktree_and_runs_rustc() {
    let (data_dir, _guard) = make_temp_dir("sandbox");
    let db_path = data_dir.join("auth.redb");
    let store = Arc::new(Store::Redb(RedbStore::open(&db_path).unwrap()));
    let secrets = SecretBundle {
        signing_keys: parse_signing_keys("v1:sandbox-secret").unwrap(),
        srevar_bootstrap: SecretString::new("sandbox-boot"),
        v1_gateway_key: None,
        webhook_hmac: None,
        cloud_relay_token: None,
        gemini_keys: Vec::new(),
    };
    let auth = Arc::new(
        AuthService::new(
            &secrets,
            ReplayRepo::new(store),
            Vec::new(),
            false,
            false,
            60,
        )
        .unwrap(),
    );
    let sandbox = RingSandboxExecutor::new(&data_dir, None, Some(auth.clone()), true);

    let mint_servant = || {
        mint_token(
            &auth.keyring,
            "local-agent",
            Audience::Servant,
            vec!["exec:session".into()],
            300,
            Some("sess-1".into()),
            None,
            now_unix_secs(),
        )
        .unwrap()
        .0
    };

    // 1. Missing servant token -> 401 Unauthorized
    let err_unauth = sandbox
        .execute(ExecRequest {
            command: "rustc".into(),
            args: vec!["--version".into()],
            ring: RingLevel::Worker,
            authority: AuthorityClass::Working,
            session_id: Some("sess-1".into()),
            rel_cwd: None,
            timeout_secs: Some(10),
            servant_token: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err_unauth.status_code(), StatusCode::UNAUTHORIZED);

    // 2. Disallowed binary `rm` -> 403 Forbidden
    let err_rm = sandbox
        .execute(ExecRequest {
            command: "rm".into(),
            args: vec!["-rf".into(), "/".into()],
            ring: RingLevel::Worker,
            authority: AuthorityClass::Working,
            session_id: Some("sess-1".into()),
            rel_cwd: None,
            timeout_secs: Some(10),
            servant_token: Some(mint_servant()),
        })
        .await
        .unwrap_err();
    assert_eq!(err_rm.status_code(), StatusCode::FORBIDDEN);

    // 3. Shell injection metacharacter -> 403 Forbidden
    let err_inj = sandbox
        .execute(ExecRequest {
            command: "rustc".into(),
            args: vec!["--version; id".into()],
            ring: RingLevel::Worker,
            authority: AuthorityClass::Working,
            session_id: Some("sess-1".into()),
            rel_cwd: None,
            timeout_secs: Some(10),
            servant_token: Some(mint_servant()),
        })
        .await
        .unwrap_err();
    assert_eq!(err_inj.status_code(), StatusCode::FORBIDDEN);

    // 4. Worker attempting CORE authority -> 403 Forbidden
    let err_core = sandbox
        .execute(ExecRequest {
            command: "rustc".into(),
            args: vec!["--version".into()],
            ring: RingLevel::Worker,
            authority: AuthorityClass::Core,
            session_id: Some("sess-1".into()),
            rel_cwd: None,
            timeout_secs: Some(10),
            servant_token: Some(mint_servant()),
        })
        .await
        .unwrap_err();
    assert_eq!(err_core.status_code(), StatusCode::FORBIDDEN);

    // 5. Path traversal in rel_cwd -> 403 Forbidden
    let err_trav = sandbox
        .execute(ExecRequest {
            command: "rustc".into(),
            args: vec!["--version".into()],
            ring: RingLevel::Worker,
            authority: AuthorityClass::Working,
            session_id: Some("sess-1".into()),
            rel_cwd: Some("../../etc".into()),
            timeout_secs: Some(10),
            servant_token: Some(mint_servant()),
        })
        .await
        .unwrap_err();
    assert_eq!(err_trav.status_code(), StatusCode::FORBIDDEN);

    // 6. Valid allowlisted `rustc --version` runs cleanly inside isolated worktree
    let ok = sandbox
        .execute(ExecRequest {
            command: "rustc".into(),
            args: vec!["--version".into()],
            ring: RingLevel::Worker,
            authority: AuthorityClass::Working,
            session_id: Some("sess-1".into()),
            rel_cwd: None,
            timeout_secs: Some(15),
            servant_token: Some(mint_servant()),
        })
        .await
        .unwrap();
    assert_eq!(ok.exit_code, 0);
    assert!(ok.stdout.contains("rustc"));
    assert!(ok.workdir.contains("worktrees/sess-1"));
}

#[tokio::test]
async fn local_transfer_store_jails_traversal_symlinks_quota_and_corrupt_sha() {
    let (root_dir, _guard_root) = make_temp_dir("transfer-root");
    let (outside_dir, _guard_out) = make_temp_dir("transfer-outside");

    let secret_outside = outside_dir.join("secret.txt");
    std::fs::write(&secret_outside, b"top-secret").unwrap();

    // Create a symlink inside root_dir pointing outside root_dir
    #[cfg(unix)]
    std::os::unix::fs::symlink(&secret_outside, root_dir.join("escape-link.txt")).unwrap();

    let store = LocalTransferStore::new(vec![root_dir.clone()], 1024).unwrap();

    // 1. Traversal ../../etc/passwd -> 403 Forbidden
    let err_trav = store
        .read_file_chunks("../../etc/passwd", 0)
        .await
        .unwrap_err();
    assert_eq!(err_trav.status_code(), StatusCode::FORBIDDEN);

    // 2. Symlink pointing outside transfer_roots -> 403 Forbidden
    #[cfg(unix)]
    {
        let err_sym = store
            .read_file_chunks("escape-link.txt", 0)
            .await
            .unwrap_err();
        assert_eq!(err_sym.status_code(), StatusCode::FORBIDDEN);
    }

    // 3. Valid atomic write + read round-trip
    let good_data = Bytes::from_static(b"original-good-content");
    let good_sha = hex_encode(&Sha256::digest(&good_data));
    let (written_path, n) = store
        .write_file_atomic("sub/file.txt", std::slice::from_ref(&good_data), &good_sha)
        .await
        .unwrap();
    assert_eq!(n, good_data.len() as u64);
    assert_eq!(std::fs::read(&written_path).unwrap(), good_data.as_ref());

    // 4. Corrupted TrailerSha256 leaves original file untouched and deletes .part temp file
    let bad_data = Bytes::from_static(b"corrupted-overwrite");
    let err_sha = store
        .write_file_atomic("sub/file.txt", &[bad_data], "0000deadbeef")
        .await
        .unwrap_err();
    assert_eq!(err_sha.status_code(), StatusCode::BAD_REQUEST);
    assert_eq!(std::fs::read(&written_path).unwrap(), good_data.as_ref());

    let leftover_parts: Vec<_> = std::fs::read_dir(root_dir.join("sub"))
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().contains(".part."))
        .collect();
    assert!(leftover_parts.is_empty(), "temp .part file must be deleted");

    // 5. Quota exceeded (> 1024 bytes) -> 413 PayloadTooLarge
    let too_big = Bytes::from(vec![b'x'; 2048]);
    let big_sha = hex_encode(&Sha256::digest(&too_big));
    let err_quota = store
        .write_file_atomic("big.bin", &[too_big], &big_sha)
        .await
        .unwrap_err();
    assert_eq!(err_quota.status_code(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn wake_sleep_daemon_loopback_wakes_transfers_and_sleeps() {
    let (work_dir, _guard) = make_temp_dir("daemon-loop");
    let db_path = work_dir.join("hub.redb");
    let transfer_root = work_dir.join("transfer");

    // 1. Mock Pub/Sub queue delivering "wake" then "sleep"
    let acked: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let acked_srv = acked.clone();
    let pull_step = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pull_step_srv = pull_step.clone();

    let mock_pubsub = Router::new()
        .route(
            "/v1/projects/grandkeep-hosted/subscriptions/swarm-wake-local:pull",
            post(move || {
                let step = pull_step_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move {
                    let b64 = base64::engine::general_purpose::STANDARD.encode(b"{}");
                    let msg = match step {
                        0 => json!({
                            "receivedMessages": [{
                                "ackId": "ack-wake-1",
                                "message": {
                                    "messageId": "m-wake-1",
                                    "data": b64,
                                    "attributes": { "from": "cloud", "kind": "wake", "target_node": "local-pc" }
                                }
                            }]
                        }),
                        1 => json!({
                            "receivedMessages": [{
                                "ackId": "ack-sleep-1",
                                "message": {
                                    "messageId": "m-sleep-1",
                                    "data": b64,
                                    "attributes": { "from": "cloud", "kind": "sleep", "target_node": "local-pc" }
                                }
                            }]
                        }),
                        _ => json!({}),
                    };
                    Json(msg)
                }
            }),
        )
        .route(
            "/v1/projects/grandkeep-hosted/subscriptions/swarm-wake-local:acknowledge",
            post(move |Json(body): Json<Value>| {
                let acked = acked_srv.clone();
                async move {
                    if let Some(arr) = body["ackIds"].as_array() {
                        let mut g = acked.lock().unwrap();
                        for v in arr {
                            if let Some(s) = v.as_str() {
                                g.push(s.to_string());
                            }
                        }
                    }
                    Json(json!({}))
                }
            }),
        );

    let ps_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ps_addr = ps_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(ps_listener, mock_pubsub).await;
    });

    // 2. Hub with /ws/worker + /transfer/* + /dispatch
    let store = Arc::new(Store::Redb(RedbStore::open(&db_path).unwrap()));
    let secrets = SecretBundle {
        signing_keys: parse_signing_keys("v1:daemon-hub-secret").unwrap(),
        srevar_bootstrap: SecretString::new("daemon-boot-secret"),
        v1_gateway_key: None,
        webhook_hmac: None,
        cloud_relay_token: None,
        gemini_keys: Vec::new(),
    };
    let auth = Arc::new(
        AuthService::new(
            &secrets,
            ReplayRepo::new(store.clone()),
            Vec::new(),
            false,
            false,
            120,
        )
        .unwrap(),
    );
    let shutdown = ShutdownCoordinator::new(Duration::from_secs(5));
    let registry = Arc::new(NodeRegistry::new(NodeRepo::new(store)));
    let dispatcher = Arc::new(Dispatcher::new(registry.clone()));
    let bridge = BridgeState::new(
        auth.clone(),
        shutdown.clone(),
        registry,
        None,
        Arc::new(tokio::sync::RwLock::new(None)),
    );
    dispatcher.attach_tunnel(bridge.hub.clone()).await;

    let hub_router = build_core_router(
        EdgeState {
            auth: auth.clone(),
            shutdown: shutdown.clone(),
            build_info: BuildInfo::for_profile(Profile::Cloud),
        },
        &[],
        Some(bridge.control_routes()),
        None,
        bridge.transfer_routes(),
    );
    let hub_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hub_addr = hub_listener.local_addr().unwrap();
    let hub_sd = shutdown.clone();
    tokio::spawn(async move {
        let _ = serve(hub_listener, hub_router, hub_sd).await;
    });

    // 3. Create WakeSleepDaemon
    let bus = Arc::new(PubSubWakeBus::with_mock_endpoint(
        format!("http://{ps_addr}"),
        "grandkeep-hosted",
        "swarm-wake",
        "local",
        "mock-tok",
    ));
    let transfer_store =
        Arc::new(LocalTransferStore::new(vec![transfer_root], 5 * 1024 * 1024).unwrap());
    let daemon = Arc::new(WakeSleepDaemon::new(
        "local-pc",
        "local",
        "swarm-wake-local",
        bus,
        Arc::new(DeterministicClassifier),
        transfer_store,
    ));
    assert_eq!(daemon.state().await, DaemonState::Sleeping);

    // 4. First poll receives "wake" -> starts tunnel session -> ack-after-handling
    let stop_tunnel = CancellationToken::new();
    let stop_clone = stop_tunnel.clone();
    let d_clone = daemon.clone();
    let hub_base = format!("http://{hub_addr}");

    let tunnel_handle: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>> = Arc::new(Mutex::new(None));
    let th_ref = tunnel_handle.clone();

    let decisions = daemon
        .poll_once(move |decision, _msg| {
            let d = d_clone.clone();
            let stop = stop_clone.clone();
            let base = hub_base.clone();
            let th = th_ref.clone();
            async move {
                if matches!(decision, WakeDecision::WakeAndConnect { .. }) {
                    let h = tokio::spawn(async move {
                        let _ = d
                            .run_tunnel_session(&base, "daemon-boot-secret", stop)
                            .await;
                    });
                    *th.lock().unwrap() = Some(h);
                }
                Ok(())
            }
        })
        .await
        .unwrap();
    assert_eq!(decisions.len(), 1);
    assert_eq!(*acked.lock().unwrap(), vec!["ack-wake-1".to_string()]);

    // Wait for daemon tunnel to become Active
    for _ in 0..40 {
        if daemon.state().await == DaemonState::Active && bridge.hub.active_connection_count() == 1
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(daemon.state().await, DaemonState::Active);

    // 5. Run dispatch + PUT/GET /transfer/local-pc over the real daemon tunnel!
    let disp_res = dispatcher
        .forward(
            "local-pc",
            DispatchRequest {
                method: "POST".into(),
                path: "/ping-worker".into(),
                headers: Vec::new(),
                body: Some(Bytes::from_static(b"hello-daemon")),
                timeout: Duration::from_secs(5),
            },
        )
        .await
        .unwrap();
    assert_eq!(disp_res.status, 200);
    let disp_json: Value = serde_json::from_slice(&disp_res.body).unwrap();
    assert_eq!(disp_json["node_id"], "local-pc");
    assert_eq!(disp_json["received_bytes"], 12);

    let client = reqwest::Client::new();
    let (write_tok, _) = mint_token(
        &auth.keyring,
        "remote-seat",
        Audience::Dispatch,
        vec!["transfer:write".into()],
        300,
        None,
        None,
        now_unix_secs(),
    )
    .unwrap();
    let payload = b"remote-to-local-disk-payload";
    let put_resp = client
        .put(format!(
            "http://{hub_addr}/transfer/local-pc?path=handoff/hello.txt"
        ))
        .bearer_auth(&write_tok)
        .body(payload.as_slice())
        .send()
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);

    let (read_tok, _) = mint_token(
        &auth.keyring,
        "remote-seat",
        Audience::Dispatch,
        vec!["transfer:read".into()],
        300,
        None,
        None,
        now_unix_secs(),
    )
    .unwrap();
    let get_bytes = client
        .get(format!(
            "http://{hub_addr}/transfer/local-pc?path=handoff/hello.txt"
        ))
        .bearer_auth(&read_tok)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(get_bytes.as_ref(), payload);

    // 6. Second poll receives "sleep" -> cancels tunnel -> drains cleanly back to Sleeping
    let stop_for_sleep = stop_tunnel.clone();
    let sleep_decisions = daemon
        .poll_once(move |decision, _msg| {
            let stop = stop_for_sleep.clone();
            async move {
                if matches!(decision, WakeDecision::Sleep) {
                    stop.cancel();
                }
                Ok(())
            }
        })
        .await
        .unwrap();
    assert_eq!(sleep_decisions, vec![WakeDecision::Sleep]);
    assert_eq!(
        *acked.lock().unwrap(),
        vec!["ack-wake-1".to_string(), "ack-sleep-1".to_string()]
    );

    let h = tunnel_handle.lock().unwrap().take().unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(2), h).await;
    assert_eq!(daemon.state().await, DaemonState::Sleeping);

    shutdown.trigger_shutdown();
}

#[tokio::test]
async fn servant_client_uses_session_paths_and_scales_token_ttl_above_exec_timeout() {
    use axum::extract::Path;
    use axum::http::HeaderMap;
    use axum::routing::delete;
    use grandkeep_server::auth::keyring::Keyring;
    use grandkeep_server::auth::tokens::verify_token;
    use grandkeep_server::dispatch::registry::{NodeInfo, NodeTransport};
    use grandkeep_server::exec::ExecResult;
    use grandkeep_server::exec::servant::ServantClient;

    let (work_dir, _guard) = make_temp_dir("servant-ttl");
    let db_path = work_dir.join("servant.redb");
    let store = Arc::new(Store::Redb(RedbStore::open(&db_path).unwrap()));
    let keyring = Keyring::new(parse_signing_keys("v1:servant-ttl-secret").unwrap()).unwrap();
    let keyring_srv = keyring.clone();

    let seen_ttl = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let seen_ttl_srv = seen_ttl.clone();

    let servant_app = Router::new()
        .route("/session", post(|| async { Json(json!({ "ok": true })) }))
        .route(
            "/session/{sid}/exec",
            post(move |Path(sid): Path<String>, headers: HeaderMap| {
                let kr = keyring_srv.clone();
                let ttl_out = seen_ttl_srv.clone();
                async move {
                    let bearer = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.strip_prefix("Bearer "))
                        .unwrap();
                    let claims = verify_token(
                        &kr,
                        bearer,
                        Audience::Servant,
                        Some("exec:session"),
                        now_unix_secs(),
                    )
                    .unwrap();
                    ttl_out.store(claims.exp - claims.iat, std::sync::atomic::Ordering::SeqCst);
                    Json(ExecResult {
                        exit_code: 0,
                        stdout: format!("ok:{sid}"),
                        stderr: String::new(),
                        timed_out: false,
                        workdir: "/work".into(),
                    })
                }
            }),
        )
        .route(
            "/session/{sid}",
            delete(|| async { Json(json!({ "closed": true })) }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, servant_app).await;
    });

    let registry = Arc::new(NodeRegistry::new(NodeRepo::new(store)));
    registry
        .register(NodeInfo {
            node_id: "servant-1".into(),
            name: "Local Servant".into(),
            capabilities: vec!["rust_exec".into()],
            transport: NodeTransport::DirectHttp {
                base_url: format!("http://{addr}"),
            },
            max_concurrency: 4,
            last_seen: 100,
        })
        .await
        .unwrap();

    let dispatcher = Arc::new(Dispatcher::new(registry));
    let client = ServantClient::new("servant-1", dispatcher, keyring);

    let sid = client.create_session(Some("s-600")).await.unwrap();
    let res = client
        .execute(ExecRequest {
            command: "cargo".into(),
            args: vec!["test".into()],
            ring: RingLevel::Worker,
            authority: AuthorityClass::Working,
            session_id: Some(sid.clone()),
            rel_cwd: None,
            timeout_secs: Some(600),
            servant_token: None,
        })
        .await
        .unwrap();
    assert_eq!(res.stdout, "ok:s-600");
    assert_eq!(
        seen_ttl.load(std::sync::atomic::Ordering::SeqCst),
        660,
        "servant token TTL must exceed 600s exec timeout"
    );

    let closed = client.close_session(&sid).await.unwrap();
    assert_eq!(closed["closed"], true);
}
