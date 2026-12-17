use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Json;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE, ORIGIN};
use axum::http::{HeaderValue, Request, StatusCode};
use axum::routing::post;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tower::ServiceExt;
use uuid::Uuid;

use grandkeep_server::auth::AuthService;
use grandkeep_server::auth::tickets::WS_TICKET_SUBPROTOCOL_PREFIX;
use grandkeep_server::auth::tokens::{Audience, mint_token};
use grandkeep_server::config::Profile;
use grandkeep_server::dispatch::Dispatcher;
use grandkeep_server::dispatch::registry::{NodeInfo, NodeRegistry, NodeTransport};
use grandkeep_server::edge::serve;
use grandkeep_server::edge::shutdown::ShutdownCoordinator;
use grandkeep_server::protocols::mcp::MCP_PROTOCOL_VERSION;
use grandkeep_server::protocols::{ProtocolState, build_full_router};
use grandkeep_server::providers::mock::{MockBehavior, MockProvider};
use grandkeep_server::providers::tier::{TierEntry, TierRouter};
use grandkeep_server::providers::{ProviderBackend, ProviderCaps};
use grandkeep_server::secret::{SecretBundle, SecretBytes, SecretString, parse_signing_keys};
use grandkeep_server::store::Store;
use grandkeep_server::store::redb_store::RedbStore;
use grandkeep_server::store::repos::{InboxRepo, NodeRepo, ReplayRepo, SessionRepo, TaskRepo};
use grandkeep_server::telemetry::BuildInfo;
use grandkeep_server::util::{hex_encode, now_unix_secs};

type HmacSha256 = Hmac<Sha256>;

struct TempDbGuard(PathBuf);

impl Drop for TempDbGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn test_secrets() -> SecretBundle {
    SecretBundle {
        signing_keys: parse_signing_keys("v1:protocols-test-secret").unwrap(),
        srevar_bootstrap: SecretString::new("bootstrap-proto-secret"),
        v1_gateway_key: Some(SecretString::new("v1-proto-static")),
        webhook_hmac: Some(SecretBytes::new(b"github-proto-secret".to_vec())),
        cloud_relay_token: None,
        gemini_keys: Vec::new(),
    }
}

fn make_state_with_store(
    store: Arc<Store>,
    tiers: Arc<TierRouter>,
    mcp_stateful: bool,
) -> (ProtocolState, Router) {
    let auth = Arc::new(
        AuthService::new(
            &test_secrets(),
            ReplayRepo::new(store.clone()),
            vec!["https://app.grandkeep.local".to_string()],
            false,
            false,
            120,
        )
        .unwrap(),
    );
    let registry = Arc::new(NodeRegistry::new(NodeRepo::new(store.clone())));
    let dispatcher = Arc::new(Dispatcher::new(registry.clone()));
    let shutdown = ShutdownCoordinator::new(Duration::from_secs(5));
    let state = ProtocolState::new(
        auth,
        shutdown,
        BuildInfo::for_profile(Profile::Cloud),
        tiers,
        registry,
        dispatcher,
        TaskRepo::new(store.clone()),
        SessionRepo::new(store.clone()),
        InboxRepo::new(store),
        mcp_stateful,
    );
    let router = build_full_router(state.clone(), &[], None);
    (state, router)
}

fn make_env(mcp_stateful: bool) -> (Arc<Store>, ProtocolState, Router, TempDbGuard) {
    let path = std::env::temp_dir().join(format!("grandkeep-proto-{}.redb", Uuid::new_v4()));
    let guard = TempDbGuard(path.clone());
    let store = Arc::new(Store::Redb(RedbStore::open(&path).unwrap()));
    let tiers = Arc::new(TierRouter::empty());
    let (state, router) = make_state_with_store(store.clone(), tiers, mcp_stateful);
    (store, state, router, guard)
}

fn mint_bearer(auth: &AuthService, aud: Audience, scopes: &[&str]) -> String {
    let (tok, _) = mint_token(
        &auth.keyring,
        "test-caller",
        aud,
        scopes.iter().map(|s| s.to_string()).collect(),
        300,
        None,
        None,
        now_unix_secs(),
    )
    .unwrap();
    format!("Bearer {tok}")
}

async fn json_body(resp: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

fn sign_github(secret: &[u8], raw_body: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).unwrap();
    mac.update(raw_body);
    format!("sha256={}", hex_encode(&mac.finalize().into_bytes()))
}

#[tokio::test]
async fn v1_models_chat_sync_sse_embeddings_and_images() {
    let (store, _st, _r, _guard) = make_env(false);
    let tiers = Arc::new(TierRouter::empty());
    let full_caps = ProviderCaps {
        supports_chat: true,
        supports_embeddings: true,
        supports_images: true,
        supports_tools: true,
    };

    let healthy_mock = Arc::new(MockProvider::new(
        MockBehavior::Stream(vec![
            Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"),
            Bytes::from_static(b"data: [DONE]\n\n"),
        ]),
        full_caps,
        1,
        Duration::from_secs(60),
    ));
    let quarantined_mock = Arc::new(MockProvider::new(
        MockBehavior::CanaryFailEmbeddingsOnly,
        full_caps,
        1,
        Duration::from_secs(60),
    ));

    tiers
        .insert_tier(TierEntry::new(
            "healthy-mock",
            "healthy-mock",
            ProviderBackend::Mock(healthy_mock),
            false,
        ))
        .await;
    tiers
        .insert_tier(TierEntry::new(
            "poisoned-8081",
            "poisoned-8081",
            ProviderBackend::Mock(quarantined_mock),
            true,
        ))
        .await;
    tiers.run_local_canaries().await;

    let (state, router) = make_state_with_store(store, tiers, false);

    // 1. /v1/models omits quarantined tier
    let resp = router
        .clone()
        .oneshot(
            Request::get("/v1/models")
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state.auth, Audience::V1, &["llm:invoke"]),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = json_body(resp).await;
    let ids: Vec<&str> = body["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["id"].as_str())
        .collect();
    assert_eq!(ids, vec!["healthy-mock"]);

    // 2. Unknown/missing model -> 404 OpenAI error with available_models
    let resp_404 = router
        .clone()
        .oneshot(
            Request::post("/v1/chat/completions")
                .header(CONTENT_TYPE, "application/json")
                .header(axum::http::header::AUTHORIZATION, "Bearer v1-proto-static")
                .body(Body::from(
                    json!({ "model": "router", "messages": [] }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_404.status(), StatusCode::NOT_FOUND);
    let err_body = json_body(resp_404).await;
    assert_eq!(err_body["error"]["code"], "model_not_found");
    assert_eq!(
        err_body["error"]["available_models"],
        json!(["healthy-mock", "poisoned-8081"])
    );

    // 3. Sync chat completion
    let resp_sync = router
        .clone()
        .oneshot(
            Request::post("/v1/chat/completions")
                .header(CONTENT_TYPE, "application/json")
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state.auth, Audience::V1, &["llm:invoke"]),
                )
                .body(Body::from(
                    json!({ "model": "healthy-mock", "messages": [{"role": "user", "content": "hi"}], "stream": false }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_sync.status(), StatusCode::OK);
    let sync_json = json_body(resp_sync).await;
    assert_eq!(sync_json["choices"][0]["message"]["content"], "mock-ok");

    // 4. Streaming raw SSE with anti-buffering headers
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_shutdown = state.shutdown.clone();
    let srv_router = router.clone();
    tokio::spawn(async move {
        let _ = serve(listener, srv_router, srv_shutdown).await;
    });

    let client = reqwest::Client::new();
    let sse_resp = client
        .post(format!("http://{addr}/v1/chat/completions"))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&state.auth, Audience::V1, &["llm:invoke"]),
        )
        .json(&json!({ "model": "healthy-mock", "messages": [{"role": "user", "content": "hi"}], "stream": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    assert_eq!(sse_resp.headers().get(CACHE_CONTROL).unwrap(), "no-cache");
    assert_eq!(sse_resp.headers().get("x-accel-buffering").unwrap(), "no");
    let sse_text = sse_resp.text().await.unwrap();
    assert!(sse_text.contains("\"content\":\"hi\""));
    assert!(sse_text.contains("data: [DONE]"));

    // 5. Embeddings & Images
    let resp_emb = router
        .clone()
        .oneshot(
            Request::post("/v1/embeddings")
                .header(CONTENT_TYPE, "application/json")
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state.auth, Audience::V1, &["llm:invoke"]),
                )
                .body(Body::from(
                    json!({ "model": "healthy-mock", "input": "hello" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_emb.status(), StatusCode::OK);

    let resp_img = router
        .oneshot(
            Request::post("/v1/images/generations")
                .header(CONTENT_TYPE, "application/json")
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state.auth, Audience::V1, &["llm:invoke"]),
                )
                .body(Body::from(
                    json!({ "model": "healthy-mock", "prompt": "cat" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_img.status(), StatusCode::OK);

    state.shutdown.trigger_shutdown();
}

#[tokio::test]
async fn a2a_agent_card_sanitization_idempotency_stream_and_resubscribe() {
    let (store, _s, _r, _guard) = make_env(false);
    let tiers = Arc::new(TierRouter::empty());
    let chat_mock = Arc::new(MockProvider::new(
        MockBehavior::Ok(json!({"choices":[{"message":{"content":"done"}}]})),
        ProviderCaps::default(),
        1,
        Duration::from_secs(60),
    ));
    tiers
        .insert_tier(TierEntry::new(
            "a2a-tier",
            "a2a-tier",
            ProviderBackend::Mock(chat_mock.clone()),
            false,
        ))
        .await;

    let (state, router) = make_state_with_store(store.clone(), tiers.clone(), false);

    // Register private LAN + loopback DirectHttp nodes
    state
        .registry
        .register(NodeInfo {
            node_id: "win-lan".into(),
            name: "LAN Worker".into(),
            capabilities: vec!["rust_exec".into()],
            transport: NodeTransport::DirectHttp {
                base_url: "http://10.0.0.42:8080".into(),
            },
            max_concurrency: 4,
            last_seen: 100,
        })
        .await
        .unwrap();
    state
        .registry
        .register(NodeInfo {
            node_id: "local-loopback".into(),
            name: "Loopback Worker".into(),
            capabilities: vec!["llm".into()],
            transport: NodeTransport::DirectHttp {
                base_url: "http://127.0.0.1:9001".into(),
            },
            max_concurrency: 4,
            last_seen: 101,
        })
        .await
        .unwrap();

    // 1. Public agent-card.json & agent.json strip all LAN/loopback IPs & base_url
    for path in ["/.well-known/agent-card.json", "/.well-known/agent.json"] {
        let resp = router
            .clone()
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let card = json_body(resp).await;
        assert_eq!(card["capabilities"]["streaming"], true);
        let raw_str = card.to_string();
        assert!(!raw_str.contains("10.0.0."));
        assert!(!raw_str.contains("127.0.0.1"));
        assert!(!raw_str.contains("base_url"));
    }

    // 2. Duplicate message/send with same messageId executes MockProvider ONLY ONCE
    let send_payload = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "message/send",
        "params": {
            "message": {
                "messageId": "dedupe-42",
                "parts": [{ "text": "hello world" }]
            },
            "metadata": { "grandkeep": { "model": "a2a-tier" } }
        }
    })
    .to_string();

    let r1 = json_body(
        router
            .clone()
            .oneshot(
                Request::post("/a2a")
                    .header(CONTENT_TYPE, "application/json")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        mint_bearer(&state.auth, Audience::A2a, &["a2a:invoke"]),
                    )
                    .body(Body::from(send_payload.clone()))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let r2 = json_body(
        router
            .clone()
            .oneshot(
                Request::post("/a2a")
                    .header(CONTENT_TYPE, "application/json")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        mint_bearer(&state.auth, Audience::A2a, &["a2a:invoke"]),
                    )
                    .body(Body::from(send_payload))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(r1["result"]["id"], "msg:dedupe-42");
    assert_eq!(r1["result"]["status"]["state"], "completed");
    assert_eq!(r1["result"]["id"], r2["result"]["id"]);
    assert_eq!(chat_mock.total_attempts(), 1);

    // 3. message/stream & tasks/resubscribe across fresh ProtocolState reload
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (state_b, router_b) = make_state_with_store(store.clone(), tiers, false);
    let srv_shutdown = state_b.shutdown.clone();
    tokio::spawn(async move {
        let _ = serve(listener, router_b.clone(), srv_shutdown).await;
    });

    // Stream task over HTTP from state_b
    let client = reqwest::Client::new();
    let stream_resp = client
        .post(format!("http://{addr}/a2a"))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&state_b.auth, Audience::A2a, &["a2a:invoke"]),
        )
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "message/stream",
            "params": {
                "message": { "messageId": "stream-99", "parts": [{ "text": "stream me" }] }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(stream_resp.status(), StatusCode::OK);
    let stream_body = stream_resp.text().await.unwrap();
    assert!(stream_body.contains("event: task"));
    assert!(stream_body.contains("completed"));

    // Simulate cold start / persisted "working" task already in RedbStore, then resubscribe on fresh state_b
    let working_tid = "resub-working-1";
    state
        .tasks
        .create_idempotent(
            working_tid,
            json!({
                "id": working_tid,
                "status": { "state": "working", "timestamp": 100 },
                "artifacts": [],
                "metadata": {}
            }),
            Some(Duration::from_secs(3600)),
        )
        .await
        .unwrap();

    let mut resub_resp = client
        .post(format!("http://{addr}/a2a"))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&state_b.auth, Audience::A2a, &["a2a:invoke"]),
        )
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tasks/resubscribe",
            "params": { "id": working_tid }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resub_resp.status(), StatusCode::OK);

    // First SSE chunk replays persisted "working" snapshot
    let first_chunk = tokio::time::timeout(Duration::from_secs(2), resub_resp.chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let first_txt = String::from_utf8_lossy(&first_chunk);
    assert!(
        first_txt.contains("working"),
        "expected working snapshot: {first_txt}"
    );

    // Cancel task via state_b -> live SSE stream receives "canceled" terminal event and finishes
    let cancel_res = client
        .post(format!("http://{addr}/a2a"))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&state_b.auth, Audience::A2a, &["a2a:invoke"]),
        )
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tasks/cancel",
            "params": { "id": working_tid }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(cancel_res.status(), StatusCode::OK);

    let mut rest = String::new();
    while let Some(chunk) = tokio::time::timeout(Duration::from_secs(2), resub_resp.chunk())
        .await
        .unwrap()
        .unwrap()
    {
        rest.push_str(&String::from_utf8_lossy(&chunk));
    }
    assert!(
        rest.contains("canceled"),
        "expected live canceled update: {rest}"
    );

    state_b.shutdown.trigger_shutdown();
}

#[tokio::test]
async fn mcp_protocol_pin_notifications_stateful_gating_and_tools() {
    // 1. Stateless mode (mcp_stateful = false)
    let (store, state, router, _guard) = make_env(false);
    let llm_mock = Arc::new(MockProvider::new(
        MockBehavior::Ok(json!({"choices":[]})),
        ProviderCaps::default(),
        1,
        Duration::from_secs(60),
    ));
    state
        .tiers
        .insert_tier(TierEntry::new(
            "should-never-call",
            "should-never-call",
            ProviderBackend::Mock(llm_mock.clone()),
            false,
        ))
        .await;

    // 2025-03-26 accepted
    let init_ok = router
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(CONTENT_TYPE, "application/json")
                .header("MCP-Protocol-Version", MCP_PROTOCOL_VERSION)
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state.auth, Audience::Mcp, &["mcp:invoke"]),
                )
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "initialize",
                        "params": { "protocolVersion": MCP_PROTOCOL_VERSION }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(init_ok.status(), StatusCode::OK);
    assert!(init_ok.headers().get("mcp-session-id").is_none());

    // 2024-01-01 rejected with 400
    let init_bad = router
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(CONTENT_TYPE, "application/json")
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state.auth, Audience::Mcp, &["mcp:invoke"]),
                )
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "initialize",
                        "params": { "protocolVersion": "2024-01-01" }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(init_bad.status(), StatusCode::BAD_REQUEST);

    // Notification omits id -> 202 Accepted
    let notif = router
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(CONTENT_TYPE, "application/json")
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state.auth, Audience::Mcp, &["mcp:invoke"]),
                )
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(notif.status(), StatusCode::ACCEPTED);
    assert!(notif.headers().get("mcp-session-id").is_none());

    // GET /mcp rejects in stateless mode with 405
    let get_stateless = router
        .clone()
        .oneshot(
            Request::get("/mcp")
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state.auth, Audience::Mcp, &["mcp:invoke"]),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_stateless.status(), StatusCode::METHOD_NOT_ALLOWED);

    // tools/list returns exact 5 tools
    let tools_resp = json_body(
        router
            .clone()
            .oneshot(
                Request::post("/mcp")
                    .header(CONTENT_TYPE, "application/json")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        mint_bearer(&state.auth, Audience::Mcp, &["mcp:invoke"]),
                    )
                    .body(Body::from(
                        json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list" }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let names: BTreeSet<&str> = tools_resp["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert_eq!(
        names,
        BTreeSet::from([
            "dispatch",
            "list_nodes",
            "mailbox_read",
            "mailbox_say",
            "rust_exec",
        ])
    );

    // rust_exec without worker fails cleanly WITHOUT touching LLM tiers
    let rust_err = router
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(CONTENT_TYPE, "application/json")
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state.auth, Audience::Mcp, &["mcp:invoke"]),
                )
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "tools/call",
                        "params": { "name": "rust_exec", "arguments": { "command": "cargo test" } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rust_err.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(llm_mock.total_attempts(), 0);

    // mailbox_say + mailbox_read
    let say_resp = router
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(CONTENT_TYPE, "application/json")
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state.auth, Audience::Mcp, &["mcp:invoke"]),
                )
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 5,
                        "method": "tools/call",
                        "params": {
                            "name": "mailbox_say",
                            "arguments": { "from": "a", "to": "desk", "message": "sync ready" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(say_resp.status(), StatusCode::OK);

    let read_resp = json_body(
        router
            .clone()
            .oneshot(
                Request::post("/mcp")
                    .header(CONTENT_TYPE, "application/json")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        mint_bearer(&state.auth, Audience::Mcp, &["mcp:invoke"]),
                    )
                    .body(Body::from(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 6,
                            "method": "tools/call",
                            "params": {
                                "name": "mailbox_read",
                                "arguments": { "to": "desk", "wait_secs": 0 }
                            }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        read_resp["result"]["structuredContent"]["messages"][0]["message"],
        "sync ready"
    );

    // Long-poll mailbox_read aborts quickly on shutdown trigger
    let r_lp = router.clone();
    let tok_lp = mint_bearer(&state.auth, Audience::Mcp, &["mcp:invoke"]);
    let t0 = Instant::now();
    let lp_task = tokio::spawn(async move {
        r_lp.oneshot(
            Request::post("/mcp")
                .header(CONTENT_TYPE, "application/json")
                .header(axum::http::header::AUTHORIZATION, tok_lp)
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 7,
                        "method": "tools/call",
                        "params": {
                            "name": "mailbox_read",
                            "arguments": { "to": "nobody-present", "wait_secs": 20 }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    state.shutdown.trigger_shutdown();
    let lp_json = json_body(lp_task.await.unwrap()).await;
    assert!(t0.elapsed() < Duration::from_millis(300));
    assert_eq!(lp_json["result"]["structuredContent"]["aborted"], true);

    // 2. Stateful mode (mcp_stateful = true): Mcp-Session-Id minted & GET /mcp returns SSE
    let (state_sf, router_sf) = make_state_with_store(store, Arc::new(TierRouter::empty()), true);
    let init_sf = router_sf
        .clone()
        .oneshot(
            Request::post("/mcp")
                .header(CONTENT_TYPE, "application/json")
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state_sf.auth, Audience::Mcp, &["mcp:invoke"]),
                )
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 10,
                        "method": "initialize",
                        "params": { "protocolVersion": MCP_PROTOCOL_VERSION }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(init_sf.status(), StatusCode::OK);
    let sid = init_sf
        .headers()
        .get("mcp-session-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sf_shutdown = state_sf.shutdown.clone();
    tokio::spawn(async move {
        let _ = serve(listener, router_sf, sf_shutdown).await;
    });
    let client = reqwest::Client::new();
    let mut sse_get = client
        .get(format!("http://{addr}/mcp"))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&state_sf.auth, Audience::Mcp, &["mcp:invoke"]),
        )
        .header("mcp-session-id", &sid)
        .send()
        .await
        .unwrap();
    assert_eq!(sse_get.status(), StatusCode::OK);
    let first = tokio::time::timeout(Duration::from_secs(1), sse_get.chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let first_str = String::from_utf8_lossy(&first);
    assert!(first_str.contains(&sid));
    state_sf.shutdown.trigger_shutdown();
}

async fn mint_acp_ws_ticket(addr: std::net::SocketAddr, client: &reqwest::Client) -> String {
    let tok_resp: Value = client
        .post(format!("http://{addr}/auth/token"))
        .bearer_auth("bootstrap-proto-secret")
        .json(&json!({ "aud": "acp", "scopes": ["acp:ws"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let vault_tok = tok_resp["token"].as_str().unwrap();

    let resp: Value = client
        .post(format!("http://{addr}/auth/ws-ticket"))
        .bearer_auth(vault_tok)
        .json(&json!({ "aud": "acp", "scopes": ["acp:ws"] }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    resp["ticket"].as_str().unwrap().to_string()
}

async fn connect_acp_ws(
    addr: std::net::SocketAddr,
    ticket: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let mut req = format!("ws://{addr}/ws/acp").into_client_request().unwrap();
    req.headers_mut().insert(
        ORIGIN,
        HeaderValue::from_static("https://app.grandkeep.local"),
    );
    req.headers_mut().insert(
        axum::http::header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_str(&format!("{WS_TICKET_SUBPROTOCOL_PREFIX}{ticket}")).unwrap(),
    );
    let (stream, resp) = tokio_tungstenite::connect_async(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);
    stream
}

async fn read_ws_rpc_result(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    expected_id: i64,
) -> (Value, Vec<Value>) {
    let mut updates = Vec::new();
    while let Some(msg) = ws.next().await {
        let msg = msg.unwrap();
        if let WsMessage::Text(txt) = msg {
            let v: Value = serde_json::from_str(&txt).unwrap();
            if v.get("id").and_then(Value::as_i64) == Some(expected_id) {
                return (v, updates);
            }
            updates.push(v);
        }
    }
    panic!("WS closed before receiving response id={expected_id}");
}

#[tokio::test]
async fn acp_12_turn_cap_across_reload_and_human_permission_gate() {
    let (store, state_a, router_a, _guard) = make_env(false);
    let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_a = listener_a.local_addr().unwrap();
    let sd_a = state_a.shutdown.clone();
    let srv_a = tokio::spawn(async move { serve(listener_a, router_a, sd_a).await });

    let client = reqwest::Client::new();
    let ticket1 = mint_acp_ws_ticket(addr_a, &client).await;
    let mut ws1 = connect_acp_ws(addr_a, &ticket1).await;

    // session/new
    ws1.send(WsMessage::Text(
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "session/new",
            "params": { "sessionId": "sess-persist-1" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let (new_res, _) = read_ws_rpc_result(&mut ws1, 1).await;
    assert_eq!(new_res["result"]["sessionId"], "sess-persist-1");

    // Push 15 prompt turns
    for i in 1..=15 {
        let rpc_id = 100 + i;
        ws1.send(WsMessage::Text(
            json!({
                "jsonrpc": "2.0",
                "id": rpc_id,
                "method": "session/prompt",
                "params": {
                    "sessionId": "sess-persist-1",
                    "prompt": format!("prompt-{i}")
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let (res, updates) = read_ws_rpc_result(&mut ws1, rpc_id).await;
        assert!(updates.iter().any(|u| u["method"] == "session/update"));
        let expected_cap = (i as usize).min(12);
        assert_eq!(res["result"]["turnCount"], expected_cap);
    }

    // Close server A cleanly -> verify WS Close(1001) on shutdown drain
    state_a.shutdown.trigger_shutdown();
    let close_frame = tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(msg) = ws1.next().await {
            if let Ok(WsMessage::Close(Some(f))) = msg {
                return u16::from(f.code);
            }
        }
        0
    })
    .await
    .unwrap();
    assert_eq!(close_frame, 1001);
    let _ = srv_a.await;

    // Cold-start fresh ProtocolState over the same RedbStore
    let (state_b, router_b) = make_state_with_store(store, Arc::new(TierRouter::empty()), false);
    let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_b = listener_b.local_addr().unwrap();
    let sd_b = state_b.shutdown.clone();
    let _srv_b = tokio::spawn(async move { serve(listener_b, router_b, sd_b).await });

    let ticket2 = mint_acp_ws_ticket(addr_b, &client).await;
    let mut ws2 = connect_acp_ws(addr_b, &ticket2).await;

    // session/load preserves latest 12 turns (4..=15)
    ws2.send(WsMessage::Text(
        json!({
            "jsonrpc": "2.0",
            "id": 200,
            "method": "session/load",
            "params": { "sessionId": "sess-persist-1" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let (loaded, _) = read_ws_rpc_result(&mut ws2, 200).await;
    let turns = loaded["result"]["turns"].as_array().unwrap();
    assert_eq!(turns.len(), 12);
    assert_eq!(turns[0]["prompt"], "prompt-4");
    assert_eq!(turns[11]["prompt"], "prompt-15");

    // session/list includes sess-persist-1
    ws2.send(WsMessage::Text(
        json!({ "jsonrpc": "2.0", "id": 201, "method": "session/list", "params": {} })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let (listed, _) = read_ws_rpc_result(&mut ws2, 201).await;
    assert_eq!(
        listed["result"]["sessions"][0]["sessionId"],
        "sess-persist-1"
    );
    assert_eq!(listed["result"]["sessions"][0]["turnCount"], 12);

    // Permission gate test: link to a working A2A task -> request_permission MUST NOT auto-grant
    let gated_task_id = "task-gated-1";
    state_b
        .tasks
        .create_idempotent(
            gated_task_id,
            json!({
                "id": gated_task_id,
                "status": { "state": "working", "timestamp": 100 },
                "artifacts": [],
                "metadata": {}
            }),
            Some(Duration::from_secs(3600)),
        )
        .await
        .unwrap();

    ws2.send(WsMessage::Text(
        json!({
            "jsonrpc": "2.0",
            "id": 300,
            "method": "session/request_permission",
            "params": {
                "sessionId": "sess-persist-1",
                "taskId": gated_task_id,
                "toolCall": { "tool": "rust_exec", "command": "cargo test" }
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    // Receives input-required update; does NOT immediately receive RPC result id=300
    let mut perm_id = String::new();
    while let Some(msg) = tokio::time::timeout(Duration::from_secs(2), ws2.next())
        .await
        .unwrap()
    {
        if let WsMessage::Text(txt) = msg.unwrap() {
            let v: Value = serde_json::from_str(&txt).unwrap();
            assert!(
                v.get("id").is_none(),
                "permission MUST NOT auto-grant before /api/inbox resolve: {v}"
            );
            if v["params"]["update"]["sessionUpdate"] == "permission_pending" {
                assert_eq!(v["params"]["update"]["status"], "input-required");
                perm_id = v["params"]["update"]["permissionId"]
                    .as_str()
                    .unwrap()
                    .to_string();
                break;
            }
        }
    }
    assert!(perm_id.starts_with("perm:"));

    // Confirm linked task entered `input-required`
    let task_state: Value = client
        .post(format!("http://{addr_b}/a2a"))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&state_b.auth, Audience::A2a, &["a2a:invoke"]),
        )
        .json(&json!({ "jsonrpc": "2.0", "id": 301, "method": "tasks/get", "params": { "id": gated_task_id } }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(task_state["result"]["status"]["state"], "input-required");

    // Verify no auto-grant while sitting unresolved for 50ms
    let early = tokio::time::timeout(Duration::from_millis(50), ws2.next()).await;
    assert!(
        early.is_err(),
        "WS should stay blocked waiting for human approval"
    );

    // Resolve via POST /api/inbox/{id}/resolve
    let resolved: Value = client
        .post(format!("http://{addr_b}/api/inbox/{perm_id}/resolve"))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&state_b.auth, Audience::Inbox, &["inbox:write"]),
        )
        .json(&json!({ "decision": "approved", "note": "human ok" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resolved["status"], "resolved");

    // WS now receives the permission RPC result for id=300
    let (perm_res, _) =
        tokio::time::timeout(Duration::from_secs(2), read_ws_rpc_result(&mut ws2, 300))
            .await
            .unwrap();
    assert_eq!(perm_res["result"]["permissionId"], perm_id);
    assert_eq!(perm_res["result"]["outcome"], "approved");

    // Linked task moved out of input-required back to working
    let task_after: Value = client
        .post(format!("http://{addr_b}/a2a"))
        .header(
            reqwest::header::AUTHORIZATION,
            mint_bearer(&state_b.auth, Audience::A2a, &["a2a:invoke"]),
        )
        .json(&json!({ "jsonrpc": "2.0", "id": 302, "method": "tasks/get", "params": { "id": gated_task_id } }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(task_after["result"]["status"]["state"], "working");

    state_b.shutdown.trigger_shutdown();
}

#[tokio::test]
async fn github_webhook_loop_guard_replay_and_nodes_dispatch_routes() {
    let (_store, state, router, _guard) = make_env(false);

    // 1. Valid GitHub webhook creates inbox item + replay ignores
    let body1 =
        br#"{"action":"opened","sender":{"login":"eezybriezy"},"pull_request":{"number":7}}"#;
    let sig1 = sign_github(b"github-proto-secret", body1);

    let r1 = router
        .clone()
        .oneshot(
            Request::post("/api/webhooks/github")
                .header(CONTENT_TYPE, "application/json")
                .header("x-hub-signature-256", &sig1)
                .header("x-github-delivery", "deliv-proto-1")
                .header("x-github-event", "pull_request")
                .body(Body::from(body1.as_slice()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::ACCEPTED);

    // Replay same delivery -> duplicate_ignored
    let r2 = json_body(
        router
            .clone()
            .oneshot(
                Request::post("/api/webhooks/github")
                    .header(CONTENT_TYPE, "application/json")
                    .header("x-hub-signature-256", &sig1)
                    .header("x-github-delivery", "deliv-proto-1")
                    .header("x-github-event", "pull_request")
                    .body(Body::from(body1.as_slice()))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(r2["status"], "duplicate_ignored");

    // 2. Self-loop comment from grandkeep-bot -> ignored_self_loop, NOT added to inbox
    let bot_body = br#"{"action":"created","sender":{"login":"grandkeep-bot"},"comment":{"body":"review done"}}"#;
    let sig_bot = sign_github(b"github-proto-secret", bot_body);
    let r_bot = json_body(
        router
            .clone()
            .oneshot(
                Request::post("/api/webhooks/github")
                    .header(CONTENT_TYPE, "application/json")
                    .header("x-hub-signature-256", &sig_bot)
                    .header("x-github-delivery", "deliv-bot-1")
                    .header("x-github-event", "issue_comment")
                    .body(Body::from(bot_body.as_slice()))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(r_bot["status"], "ignored_self_loop");

    let inbox_list = json_body(
        router
            .clone()
            .oneshot(
                Request::get("/api/inbox")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        mint_bearer(&state.auth, Audience::Inbox, &["inbox:read"]),
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let items = inbox_list["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["id"], "gh:deliv-proto-1");

    // 3. /nodes/register -> GET /nodes -> POST /dispatch -> DELETE /nodes/{id}
    let echo_app = Router::new().route(
        "/work",
        post(|Json(body): Json<Value>| async move { Json(json!({ "echo": body })) }),
    );
    let echo_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let echo_addr = echo_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(echo_listener, echo_app).await;
    });

    let reg = router
        .clone()
        .oneshot(
            Request::post("/nodes/register")
                .header(CONTENT_TYPE, "application/json")
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state.auth, Audience::Nodes, &["nodes:register"]),
                )
                .body(Body::from(
                    json!({
                        "node_id": "worker-1",
                        "name": "Worker 1",
                        "capabilities": ["cargo"],
                        "transport": { "kind": "direct_http", "base_url": format!("http://{echo_addr}") },
                        "max_concurrency": 4
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reg.status(), StatusCode::CREATED);

    let dispatch_res = json_body(
        router
            .clone()
            .oneshot(
                Request::post("/dispatch")
                    .header(CONTENT_TYPE, "application/json")
                    .header(
                        axum::http::header::AUTHORIZATION,
                        mint_bearer(&state.auth, Audience::Dispatch, &["dispatch:invoke"]),
                    )
                    .body(Body::from(
                        json!({
                            "node_id": "worker-1",
                            "method": "POST",
                            "path": "/work",
                            "body": { "task": "compile" }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(dispatch_res["status"], 200);
    assert_eq!(dispatch_res["body"]["echo"]["task"], "compile");

    let del = router
        .oneshot(
            Request::delete("/nodes/worker-1")
                .header(
                    axum::http::header::AUTHORIZATION,
                    mint_bearer(&state.auth, Audience::Nodes, &["nodes:register"]),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::OK);
}
