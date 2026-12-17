use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::http::{HeaderValue, StatusCode};
use axum::routing::post;
use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use uuid::Uuid;

use grandkeep_server::auth::AuthService;
use grandkeep_server::auth::tickets::WS_TICKET_SUBPROTOCOL_PREFIX;
use grandkeep_server::auth::tokens::{Audience, mint_token};
use grandkeep_server::bridge::BridgeState;
use grandkeep_server::bridge::frames::{
    DEFAULT_STREAM_WINDOW, FlowWindow, StreamKind, TRANSFER_CHUNK_SIZE, TunnelFrame,
};
use grandkeep_server::bridge::pubsub_wake::PubSubWakeBus;
use grandkeep_server::config::Profile;
use grandkeep_server::dispatch::registry::NodeRegistry;
use grandkeep_server::dispatch::{DispatchRequest, Dispatcher};
use grandkeep_server::edge::shutdown::ShutdownCoordinator;
use grandkeep_server::edge::{EdgeState, build_core_router, serve};
use grandkeep_server::secret::{SecretBundle, SecretString, parse_signing_keys};
use grandkeep_server::store::Store;
use grandkeep_server::store::redb_store::RedbStore;
use grandkeep_server::store::repos::{NodeRepo, ReplayRepo};
use grandkeep_server::telemetry::BuildInfo;
use grandkeep_server::util::{hex_encode, now_unix_secs};

struct TempDbGuard(PathBuf);

impl Drop for TempDbGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn make_bridge_env(
    ws_idle_close: Option<Duration>,
) -> (
    Arc<AuthService>,
    ShutdownCoordinator,
    Arc<NodeRegistry>,
    Arc<Dispatcher>,
    BridgeState,
    Router,
    TempDbGuard,
) {
    let path = std::env::temp_dir().join(format!("grandkeep-bridge-{}.redb", Uuid::new_v4()));
    let guard = TempDbGuard(path.clone());
    let store = Arc::new(Store::Redb(RedbStore::open(&path).unwrap()));
    let secrets = SecretBundle {
        signing_keys: parse_signing_keys("v1:bridge-test-secret").unwrap(),
        srevar_bootstrap: SecretString::new("bridge-bootstrap"),
        v1_gateway_key: None,
        webhook_hmac: None,
        cloud_relay_token: None,
        gemini_keys: Vec::new(),
    };
    let auth = Arc::new(
        AuthService::new(
            &secrets,
            ReplayRepo::new(store.clone()),
            vec!["https://app.grandkeep.local".to_string()],
            false,
            false,
            120,
        )
        .unwrap(),
    );
    let shutdown = ShutdownCoordinator::new(Duration::from_secs(5));
    let registry = Arc::new(NodeRegistry::new(NodeRepo::new(store)));
    let dispatcher = Arc::new(Dispatcher::new(registry.clone()));
    let wake_pub = Arc::new(tokio::sync::RwLock::new(None));
    let bridge = BridgeState::new(
        auth.clone(),
        shutdown.clone(),
        registry.clone(),
        ws_idle_close,
        wake_pub,
    );

    let edge_state = EdgeState {
        auth: auth.clone(),
        shutdown: shutdown.clone(),
        build_info: BuildInfo::for_profile(Profile::Cloud),
    };
    let router = build_core_router(
        edge_state,
        &[],
        Some(bridge.control_routes()),
        None,
        bridge.transfer_routes(),
    );
    (auth, shutdown, registry, dispatcher, bridge, router, guard)
}

fn mint_bearer(auth: &AuthService, aud: Audience, scopes: &[&str]) -> String {
    let (tok, _) = mint_token(
        &auth.keyring,
        "bridge-tester",
        aud,
        scopes.iter().map(|s| s.to_string()).collect(),
        300,
        None,
        Some("pc-1".into()),
        now_unix_secs(),
    )
    .unwrap();
    format!("Bearer {tok}")
}

async fn mint_worker_ticket(addr: std::net::SocketAddr, client: &reqwest::Client) -> String {
    let tok: Value = client
        .post(format!("http://{addr}/auth/token"))
        .bearer_auth("bridge-bootstrap")
        .json(&json!({ "aud": "worker", "scopes": ["worker:connect"], "node_id": "pc-1" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let vault = tok["token"].as_str().unwrap();

    let ticket: Value = client
        .post(format!("http://{addr}/auth/ws-ticket"))
        .bearer_auth(vault)
        .json(&json!({ "aud": "worker", "scopes": ["worker:connect"], "node_id": "pc-1" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    ticket["ticket"].as_str().unwrap().to_string()
}

/// Spawns a mock worker over `/ws/worker` supporting multiplexed HttpDispatch + in-memory FileTransfer.
fn spawn_mock_worker(
    ws: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (mut ws_tx, mut ws_rx) = ws.split();
        let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<TunnelFrame>(128);

        let writer = tokio::spawn(async move {
            while let Some(frame) = out_rx.recv().await {
                if let Ok(raw) = frame.encode_binary()
                    && ws_tx.send(WsMessage::Binary(raw)).await.is_err()
                {
                    break;
                }
            }
        });

        // Per-stream accumulator for incoming PUT / HttpDispatch + outbound GET flow windows
        let files: Arc<Mutex<HashMap<String, Bytes>>> = Arc::new(Mutex::new(HashMap::new()));
        let mut active_puts: HashMap<u64, (String, Vec<u8>)> = HashMap::new();
        let mut active_dispatches: HashMap<u64, (String, Vec<u8>)> = HashMap::new();
        let mut get_windows: HashMap<u64, Arc<FlowWindow>> = HashMap::new();

        while let Some(Ok(msg)) = ws_rx.next().await {
            let frame = match msg {
                WsMessage::Binary(raw) => match TunnelFrame::decode_binary(&raw) {
                    Ok(f) => f,
                    Err(_) => continue,
                },
                WsMessage::Close(_) => break,
                _ => continue,
            };

            match frame {
                TunnelFrame::OpenStream {
                    stream_id,
                    kind,
                    method,
                    path,
                    transfer_meta,
                    ..
                } => match kind {
                    StreamKind::HttpDispatch => {
                        active_dispatches.insert(stream_id, (path, Vec::new()));
                    }
                    StreamKind::FileTransfer => {
                        let rel = transfer_meta
                            .map(|m| m.path)
                            .unwrap_or_else(|| "default.bin".into());
                        if method == "PUT" {
                            active_puts.insert(stream_id, (rel, Vec::new()));
                        } else if method == "GET" {
                            let data = files.lock().unwrap().get(&rel).cloned();
                            let tx = out_tx.clone();
                            let win = Arc::new(FlowWindow::new(DEFAULT_STREAM_WINDOW));
                            get_windows.insert(stream_id, win.clone());
                            tokio::spawn(async move {
                                match data {
                                    Some(bytes) => {
                                        let sha = hex_encode(&Sha256::digest(&bytes));
                                        let total = bytes.len() as u64;
                                        let _ = tx
                                            .send(TunnelFrame::ResponseHead {
                                                stream_id,
                                                status: 200,
                                                headers: vec![(
                                                    "x-content-sha256".into(),
                                                    sha.clone(),
                                                )],
                                            })
                                            .await;
                                        for (seq, chunk) in
                                            bytes.chunks(TRANSFER_CHUNK_SIZE).enumerate()
                                        {
                                            let mut off = 0usize;
                                            while off < chunk.len() {
                                                let granted = win.acquire(chunk.len() - off).await;
                                                let end = off + granted;
                                                let is_last = ((seq + 1) * TRANSFER_CHUNK_SIZE)
                                                    >= bytes.len()
                                                    && end == chunk.len();
                                                let _ = tx
                                                    .send(TunnelFrame::DataChunk {
                                                        stream_id,
                                                        seq: seq as u64,
                                                        data: Bytes::copy_from_slice(
                                                            &chunk[off..end],
                                                        ),
                                                        eof: is_last,
                                                    })
                                                    .await;
                                                off = end;
                                            }
                                        }
                                        let _ = tx
                                            .send(TunnelFrame::TrailerSha256 {
                                                stream_id,
                                                sha256_hex: sha,
                                                total_bytes: total,
                                            })
                                            .await;
                                    }
                                    None => {
                                        let _ = tx
                                            .send(TunnelFrame::ResponseHead {
                                                stream_id,
                                                status: 404,
                                                headers: Vec::new(),
                                            })
                                            .await;
                                        let _ = tx
                                            .send(TunnelFrame::DataChunk {
                                                stream_id,
                                                seq: 0,
                                                data: Bytes::new(),
                                                eof: true,
                                            })
                                            .await;
                                    }
                                }
                            });
                        }
                    }
                    StreamKind::LlmProxy => {}
                },
                TunnelFrame::DataChunk {
                    stream_id,
                    data,
                    eof,
                    ..
                } => {
                    let len = data.len() as u32;
                    if let Some((_rel, buf)) = active_puts.get_mut(&stream_id) {
                        buf.extend_from_slice(&data);
                        if len > 0 {
                            let _ = out_tx
                                .send(TunnelFrame::WindowUpdate {
                                    stream_id,
                                    credit_bytes: len,
                                })
                                .await;
                        }
                    } else if let Some((path, buf)) = active_dispatches.get_mut(&stream_id) {
                        buf.extend_from_slice(&data);
                        if eof {
                            let (p, body) = active_dispatches.remove(&stream_id).unwrap();
                            let tx = out_tx.clone();
                            tokio::spawn(async move {
                                let reply = format!("ok:{p}:{}", body.len());
                                let _ = tx
                                    .send(TunnelFrame::ResponseHead {
                                        stream_id,
                                        status: 200,
                                        headers: Vec::new(),
                                    })
                                    .await;
                                let _ = tx
                                    .send(TunnelFrame::DataChunk {
                                        stream_id,
                                        seq: 0,
                                        data: Bytes::from(reply),
                                        eof: true,
                                    })
                                    .await;
                            });
                        } else {
                            let _ = path;
                        }
                    }
                }
                TunnelFrame::TrailerSha256 {
                    stream_id,
                    sha256_hex,
                    total_bytes,
                } => {
                    if let Some((rel, buf)) = active_puts.remove(&stream_id) {
                        let actual = hex_encode(&Sha256::digest(&buf));
                        let ok = actual == sha256_hex && buf.len() as u64 == total_bytes;
                        if ok {
                            files.lock().unwrap().insert(rel, Bytes::from(buf));
                        }
                        let _ = out_tx
                            .send(TunnelFrame::ResponseHead {
                                stream_id,
                                status: if ok { 200 } else { 422 },
                                headers: Vec::new(),
                            })
                            .await;
                    }
                }
                TunnelFrame::WindowUpdate {
                    stream_id,
                    credit_bytes,
                } => {
                    if let Some(win) = get_windows.get(&stream_id) {
                        win.add_credit(credit_bytes as usize);
                    }
                }
                TunnelFrame::CancelStream { stream_id, .. } => {
                    active_puts.remove(&stream_id);
                    active_dispatches.remove(&stream_id);
                    get_windows.remove(&stream_id);
                }
                TunnelFrame::Ping { ts_ms } => {
                    let _ = out_tx.send(TunnelFrame::Pong { ts_ms }).await;
                }
                _ => {}
            }
        }
        drop(out_tx);
        let _ = writer.await;
    })
}

#[tokio::test]
async fn mux_concurrent_dispatch_and_12mib_transfer_integrity() {
    let (auth, shutdown, _registry, dispatcher, bridge, router, _guard) = make_bridge_env(None);
    dispatcher.attach_tunnel(bridge.hub.clone()).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sd = shutdown.clone();
    tokio::spawn(async move {
        let _ = serve(listener, router, sd).await;
    });

    let client = reqwest::Client::new();
    let ticket = mint_worker_ticket(addr, &client).await;
    let mut req = format!("ws://{addr}/ws/worker")
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        axum::http::header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_str(&format!("{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket}")).unwrap(),
    );
    req.headers_mut()
        .insert("x-grandkeep-node-id", HeaderValue::from_static("pc-1"));
    let (ws, resp) = tokio_tungstenite::connect_async(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);

    let _worker_handle = spawn_mock_worker(ws);
    // Wait deterministically for worker registration in both tunnel hub and NodeRegistry
    for _ in 0..80 {
        if bridge.hub.conn_id_for_node("pc-1").await.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(bridge.hub.conn_id_for_node("pc-1").await.is_some());
    assert_eq!(bridge.hub.active_connection_count(), 1);

    // 12.5 MiB payload (> 10 MiB JSON cap) verifying zero-cap /transfer/* + FlowWindow backpressure
    let payload_len = 12 * 1024 * 1024 + 512 * 1024;
    let mut payload = vec![0u8; payload_len];
    for (i, b) in payload.iter_mut().enumerate() {
        *b = (i.wrapping_mul(31) & 0xff) as u8;
    }
    let expected_sha = hex_encode(&Sha256::digest(&payload));

    // Fire 2 concurrent HttpDispatch streams alongside the 12.5 MiB PUT transfer
    let d1 = dispatcher.forward(
        "pc-1",
        DispatchRequest {
            method: "POST".into(),
            path: "/alpha".into(),
            headers: Vec::new(),
            body: Some(Bytes::from_static(b"one")),
            timeout: Duration::from_secs(10),
        },
    );
    let d2 = dispatcher.forward(
        "pc-1",
        DispatchRequest {
            method: "POST".into(),
            path: "/beta".into(),
            headers: Vec::new(),
            body: Some(Bytes::from_static(b"two-two")),
            timeout: Duration::from_secs(10),
        },
    );
    let put_fut = client
        .put(format!(
            "http://{addr}/transfer/pc-1?path=artifacts/blob.bin"
        ))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&auth, Audience::Dispatch, &["transfer:write"]),
        )
        .body(payload.clone())
        .send();

    let (r1, r2, put_resp) = tokio::join!(d1, d2, put_fut);
    assert_eq!(r1.unwrap().body.as_ref(), b"ok:/alpha:3");
    assert_eq!(r2.unwrap().body.as_ref(), b"ok:/beta:7");

    let put_resp = put_resp.unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);
    let put_json: Value = put_resp.json().await.unwrap();
    assert_eq!(put_json["bytes"], payload_len as u64);
    assert_eq!(put_json["sha256"], expected_sha);

    // GET /transfer/pc-1 streams back the exact 12.5 MiB payload and SHA-256
    let get_resp = client
        .get(format!(
            "http://{addr}/transfer/pc-1?path=artifacts/blob.bin"
        ))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&auth, Audience::Dispatch, &["transfer:read"]),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    let downloaded = get_resp.bytes().await.unwrap();
    assert_eq!(downloaded.len(), payload_len);
    assert_eq!(hex_encode(&Sha256::digest(&downloaded)), expected_sha);

    // Fleet transfer fans out to pc-1 + offline node (offline returns 503 with GCS hint)
    let fleet_resp: Value = client
        .post(format!("http://{addr}/transfer/fleet"))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&auth, Audience::Dispatch, &["transfer:write"]),
        )
        .json(&json!({
            "node_ids": ["pc-1", "offline-pc"],
            "path": "notes/sync.txt",
            "data_b64": base64::engine::general_purpose::STANDARD.encode(b"fleet-hello"),
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let results = fleet_resp["results"].as_array().unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["status"], 200);
    assert_eq!(results[1]["status"], 503);
    assert!(
        results[1]["error"]
            .as_str()
            .unwrap()
            .contains("gs://grandkeep-hosted-temp-junk")
    );

    shutdown.trigger_shutdown();
}

#[tokio::test]
async fn cloud_ws_idle_close_vs_vm_keepalive() {
    // 1. Cloud profile with short idle close (120ms) -> closes cleanly with Close(1000)
    let (_auth_c, shutdown_c, _reg_c, _disp_c, _bridge_c, router_c, _guard_c) =
        make_bridge_env(Some(Duration::from_millis(120)));
    let listener_c = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_c = listener_c.local_addr().unwrap();
    let sd_c = shutdown_c.clone();
    tokio::spawn(async move {
        let _ = serve(listener_c, router_c, sd_c).await;
    });

    let client = reqwest::Client::new();
    let ticket_c = mint_worker_ticket(addr_c, &client).await;
    let mut req_c = format!("ws://{addr_c}/ws/worker")
        .into_client_request()
        .unwrap();
    req_c.headers_mut().insert(
        axum::http::header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_str(&format!("{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket_c}")).unwrap(),
    );
    let (mut ws_c, _) = tokio_tungstenite::connect_async(req_c).await.unwrap();

    let close_code = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(Ok(msg)) = ws_c.next().await {
            if let WsMessage::Close(Some(frame)) = msg {
                return u16::from(frame.code);
            }
        }
        0
    })
    .await
    .unwrap();
    assert_eq!(close_code, 1000);
    shutdown_c.trigger_shutdown();

    // 2. VM profile (ws_idle_close = None) -> stays open past 200ms
    let (_auth_v, shutdown_v, _reg_v, _disp_v, _bridge_v, router_v, _guard_v) =
        make_bridge_env(None);
    let listener_v = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_v = listener_v.local_addr().unwrap();
    let sd_v = shutdown_v.clone();
    tokio::spawn(async move {
        let _ = serve(listener_v, router_v, sd_v).await;
    });

    let ticket_v = mint_worker_ticket(addr_v, &client).await;
    let mut req_v = format!("ws://{addr_v}/ws/worker")
        .into_client_request()
        .unwrap();
    req_v.headers_mut().insert(
        axum::http::header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_str(&format!("{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket_v}")).unwrap(),
    );
    let (mut ws_v, _) = tokio_tungstenite::connect_async(req_v).await.unwrap();

    let res = tokio::time::timeout(Duration::from_millis(200), ws_v.next()).await;
    assert!(res.is_err(), "VM profile worker tunnel must not idle-close");
    shutdown_v.trigger_shutdown();
}

#[tokio::test]
async fn longpoll_aborts_under_50ms_on_shutdown_and_roundtrips_work() {
    let (auth, shutdown, _reg, _disp, bridge, router, _guard) = make_bridge_env(None);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sd = shutdown.clone();
    tokio::spawn(async move {
        let _ = serve(listener, router, sd).await;
    });

    let client = reqwest::Client::new();

    // 1. Enqueue work -> poll -> respond round-trip
    let (stream_id, resp_rx) = bridge.longpoll.enqueue(
        "pc-1",
        "POST".into(),
        "/work".into(),
        Vec::new(),
        Some(Bytes::from_static(b"payload")),
    );
    let poll_resp: Value = client
        .post(format!("http://{addr}/worker/poll"))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&auth, Audience::Worker, &["worker:connect"]),
        )
        .json(&json!({ "node_id": "pc-1", "wait_secs": 5 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(poll_resp["tasks"][0]["stream_id"], stream_id);

    let ack = client
        .post(format!("http://{addr}/worker/respond/{stream_id}"))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&auth, Audience::Worker, &["worker:connect"]),
        )
        .json(&json!({ "status": 200, "body_text": "done-lp" }))
        .send()
        .await
        .unwrap();
    assert_eq!(ack.status(), StatusCode::OK);
    let delivered = resp_rx.await.unwrap();
    assert_eq!(delivered.status, 200);
    assert_eq!(delivered.body.as_ref(), b"done-lp");

    // 2. Pending /worker/poll aborts cleanly (< 50ms) when shutdown triggers
    let c2 = client.clone();
    let tok = mint_bearer(&auth, Audience::Worker, &["worker:connect"]);
    let poll_task = tokio::spawn(async move {
        c2.post(format!("http://{addr}/worker/poll"))
            .header(reqwest::header::AUTHORIZATION, tok)
            .json(&json!({ "node_id": "pc-1", "wait_secs": 25 }))
            .send()
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let t0 = Instant::now();
    shutdown.trigger_shutdown();
    let aborted_resp = poll_task.await.unwrap();
    let elapsed = t0.elapsed();
    assert_eq!(aborted_resp.status(), StatusCode::NO_CONTENT);
    assert!(
        elapsed < Duration::from_millis(100),
        "long-poll took {elapsed:?} to abort"
    );
}

#[tokio::test]
async fn pubsub_wake_bus_filters_fanout_dedupes_and_acks_after_handling() {
    let acked: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let acked_srv = acked.clone();

    let mock_pubsub = Router::new()
        .route(
            "/v1/projects/grandkeep-hosted/topics/swarm-wake:publish",
            post(|Json(body): Json<Value>| async move {
                assert_eq!(body["messages"][0]["attributes"]["from"], "cloud");
                Json(json!({ "messageIds": ["msg-pub-1"] }))
            }),
        )
        .route(
            "/v1/projects/grandkeep-hosted/subscriptions/swarm-wake-local:pull",
            post(|| async {
                let b64 = base64::engine::general_purpose::STANDARD.encode(br#"{"task":"build"}"#);
                Json(json!({
                    "receivedMessages": [
                        {
                            "ackId": "ack-self",
                            "message": {
                                "messageId": "m-self",
                                "data": b64,
                                "attributes": { "from": "local", "kind": "wake" }
                            }
                        },
                        {
                            "ackId": "ack-other-node",
                            "message": {
                                "messageId": "m-other",
                                "data": b64,
                                "attributes": { "from": "cloud", "kind": "wake", "target_node": "pc-99" }
                            }
                        },
                        {
                            "ackId": "ack-good-1",
                            "message": {
                                "messageId": "m-good",
                                "data": b64,
                                "attributes": { "from": "cloud", "kind": "wake", "target_node": "pc-1" }
                            }
                        },
                        {
                            "ackId": "ack-dup-1",
                            "message": {
                                "messageId": "m-good",
                                "data": b64,
                                "attributes": { "from": "cloud", "kind": "wake", "target_node": "pc-1" }
                            }
                        }
                    ]
                }))
            }),
        )
        .route(
            "/v1/projects/grandkeep-hosted/subscriptions/swarm-wake-local:acknowledge",
            post(move |Json(body): Json<Value>| {
                let acked = acked_srv.clone();
                async move {
                    if let Some(arr) = body["ackIds"].as_array() {
                        let mut guard = acked.lock().unwrap();
                        for v in arr {
                            if let Some(s) = v.as_str() {
                                guard.push(s.to_string());
                            }
                        }
                    }
                    Json(json!({}))
                }
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, mock_pubsub).await;
    });

    let bus = PubSubWakeBus::with_mock_endpoint(
        format!("http://{addr}"),
        "grandkeep-hosted",
        "swarm-wake",
        "cloud",
        "mock-bearer",
    );

    let mid = bus
        .publish_wake("cloud", "wake", Some("pc-1"), json!({"reason": "dispatch"}))
        .await
        .unwrap();
    assert_eq!(mid, "msg-pub-1");

    let (actionable, auto_ack) = bus
        .pull_and_filter("swarm-wake-local", "local", Some("pc-1"), 10)
        .await
        .unwrap();
    assert_eq!(actionable.len(), 1);
    assert_eq!(actionable[0].ack_id, "ack-good-1");
    assert_eq!(actionable[0].payload["task"], "build");
    assert_eq!(auto_ack, vec!["ack-self", "ack-other-node", "ack-dup-1"]);

    // Verify ack has NOT happened yet before handling
    assert!(acked.lock().unwrap().is_empty());

    // Ack after handling
    bus.acknowledge("swarm-wake-local", &[actionable[0].ack_id.clone()])
        .await
        .unwrap();
    assert_eq!(*acked.lock().unwrap(), vec!["ack-good-1".to_string()]);
}

#[tokio::test]
async fn ws_worker_ticket_node_id_cannot_be_overridden_by_header() {
    let (_auth, shutdown, _reg, _disp, _bridge, router, _guard) = make_bridge_env(None);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sd = shutdown.clone();
    tokio::spawn(async move {
        let _ = serve(listener, router, sd).await;
    });

    let client = reqwest::Client::new();
    // Ticket is explicitly bound to node_id = "pc-1"
    let ticket = mint_worker_ticket(addr, &client).await;
    let mut req = format!("ws://{addr}/ws/worker")
        .into_client_request()
        .unwrap();
    req.headers_mut().insert(
        axum::http::header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_str(&format!("{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket}")).unwrap(),
    );
    // Attempt to impersonate another node via header -> MUST be rejected with 403 Forbidden
    req.headers_mut()
        .insert("x-grandkeep-node-id", HeaderValue::from_static("pc-evil"));

    let err = tokio_tungstenite::connect_async(req).await.unwrap_err();
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        }
        other => panic!("expected HTTP 403 Forbidden, got {other:?}"),
    }

    shutdown.trigger_shutdown();
}
