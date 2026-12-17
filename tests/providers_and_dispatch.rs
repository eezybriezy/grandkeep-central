use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::Json;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{any, get, post};
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use uuid::Uuid;

use grandkeep_server::dispatch::registry::{NodeInfo, NodeRegistry, NodeTransport};
use grandkeep_server::dispatch::{DispatchRequest, Dispatcher};
use grandkeep_server::error::RouterError;
use grandkeep_server::providers::gemini::GeminiProvider;
use grandkeep_server::providers::mock::{MockBehavior, MockProvider};
use grandkeep_server::providers::openai_compat::OpenAiCompatProvider;
use grandkeep_server::providers::tier::{TierEntry, TierRouter};
use grandkeep_server::providers::{ChatRequest, ProviderBackend, ProviderCaps};
use grandkeep_server::secret::SecretString;
use grandkeep_server::store::Store;
use grandkeep_server::store::redb_store::RedbStore;
use grandkeep_server::store::repos::NodeRepo;

struct TempDbGuard(PathBuf);

impl Drop for TempDbGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn open_temp_store() -> (Arc<Store>, TempDbGuard) {
    let path = std::env::temp_dir().join(format!("grandkeep-dispatch-{}.redb", Uuid::new_v4()));
    let guard = TempDbGuard(path.clone());
    let store = Arc::new(Store::Redb(RedbStore::open(&path).unwrap()));
    (store, guard)
}

#[tokio::test]
async fn explicit_model_resolution_rejects_missing_or_router_without_fallback() {
    let router = TierRouter::empty();
    let full_caps = ProviderCaps {
        supports_chat: true,
        supports_embeddings: true,
        supports_images: true,
        supports_tools: true,
    };

    for name in ["zeta-model", "alpha-model"] {
        let mock = Arc::new(MockProvider::new(
            MockBehavior::Ok(json!({"model": name})),
            full_caps,
            1,
            Duration::from_secs(60),
        ));
        router
            .insert_tier(TierEntry::new(
                name,
                name,
                ProviderBackend::Mock(mock),
                false,
            ))
            .await;
    }

    // Exact match succeeds
    assert_eq!(
        router.resolve(Some("alpha-model")).await.unwrap().model_id,
        "alpha-model"
    );

    // None / empty / unconfigured "router" return 404 ModelNotFound with sorted available models
    for bad in [None, Some(""), Some("   "), Some("router")] {
        let err = match router.resolve(bad).await {
            Ok(t) => panic!("expected ModelNotFound for {bad:?}, got {}", t.model_id),
            Err(e) => e,
        };
        assert_eq!(err.status_code(), StatusCode::NOT_FOUND);
        match err {
            RouterError::ModelNotFound { available, .. } => {
                assert_eq!(available, vec!["alpha-model", "zeta-model"]);
            }
            other => panic!("unexpected error: {other}"),
        }
    }
}

#[tokio::test]
async fn key_failover_and_stream_accumulator_on_429() {
    let caps = ProviderCaps {
        supports_chat: true,
        supports_embeddings: false,
        supports_images: false,
        supports_tools: true,
    };

    // Sync chat failover 429 on key 0 -> 200 on key 1
    let sync_mock = Arc::new(MockProvider::new(
        MockBehavior::FailWithStatus {
            status: 429,
            then_ok: json!({"id": "ok-chat"}),
        },
        caps,
        2,
        Duration::from_secs(60),
    ));
    let stream_mock = Arc::new(MockProvider::new(
        MockBehavior::FailWithStatus {
            status: 429,
            then_ok: json!({"id": "unused"}),
        },
        caps,
        2,
        Duration::from_secs(60),
    ));

    let router = TierRouter::empty();
    router
        .insert_tier(TierEntry::new(
            "chat-failover",
            "chat-failover",
            ProviderBackend::Mock(sync_mock.clone()),
            false,
        ))
        .await;
    router
        .insert_tier(TierEntry::new(
            "stream-failover",
            "stream-failover",
            ProviderBackend::Mock(stream_mock.clone()),
            false,
        ))
        .await;

    let sync_resp = router
        .chat(Some("chat-failover"), json!({"messages": []}))
        .await
        .unwrap();
    assert_eq!(sync_resp.status, StatusCode::OK);
    let parsed: Value = serde_json::from_slice(&sync_resp.body).unwrap();
    assert_eq!(parsed["id"], "ok-chat");
    assert_eq!(sync_mock.key_attempt_history(), vec![0, 1]);

    // Streaming chat failover 429 on key 0 -> recovers on key 1 + updates StreamAccumulator
    let req_id = "req-stream-failover-1";
    let mut stream = router
        .chat_stream(Some("stream-failover"), json!({"messages": []}), req_id)
        .await
        .unwrap();
    let mut total_bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        total_bytes.extend_from_slice(&chunk.unwrap());
    }
    assert!(
        String::from_utf8_lossy(&total_bytes).contains("recovered"),
        "expected recovered chunk"
    );
    assert_eq!(stream_mock.key_attempt_history(), vec![0, 1]);

    let stats = router.accumulator.get(req_id).expect("stats recorded");
    assert_eq!(stats.key_index, 1);
    assert_eq!(stats.chunks, 2);
    assert!(stats.bytes > 0);
    assert!(stats.finished);
    assert!(stats.error.is_none());
}

#[tokio::test]
async fn canary_quarantines_8081_embeddings_only_and_gemini_uses_zero_token_probe() {
    let router = TierRouter::empty();
    let local_caps = ProviderCaps {
        supports_chat: true,
        supports_embeddings: true,
        supports_images: false,
        supports_tools: false,
    };

    // 1. MockProvider simulating :8081 embeddings-only canary failure
    let mock_8081 = Arc::new(MockProvider::new(
        MockBehavior::CanaryFailEmbeddingsOnly,
        local_caps,
        1,
        Duration::from_secs(60),
    ));
    router
        .insert_tier(TierEntry::new(
            "mock-8081",
            "mock-8081",
            ProviderBackend::Mock(mock_8081),
            true,
        ))
        .await;

    // 2. Real HTTP OpenAiCompat server returning embeddings-only JSON (no "choices") on chat canary
    let compat_app = Router::new().route(
        "/v1/chat/completions",
        post(|| async { Json(json!({ "object": "list", "data": [{ "embedding": [0.1] }] })) }),
    );
    let compat_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let compat_addr = compat_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(compat_listener, compat_app).await;
    });

    let compat = Arc::new(OpenAiCompatProvider::new(
        format!("http://{compat_addr}"),
        "local-qwen",
        Vec::new(),
        local_caps,
        Duration::from_secs(60),
    ));
    router
        .insert_tier(TierEntry::new(
            "local-compat-bad",
            "local-qwen",
            ProviderBackend::OpenAiCompat(compat),
            true,
        ))
        .await;

    // Before canary: both appear healthy in list_models()
    let before: Vec<String> = router
        .list_models()
        .await
        .into_iter()
        .map(|m| m.id)
        .collect();
    assert!(before.contains(&"mock-8081".to_string()));
    assert!(before.contains(&"local-compat-bad".to_string()));

    // Run canary -> quarantines both chat tiers
    router.run_local_canaries().await;

    let after = router.list_models().await;
    assert!(
        after.is_empty(),
        "quarantined tiers excluded from list_models"
    );

    for id in ["mock-8081", "local-compat-bad"] {
        let err = router
            .chat(Some(id), json!({"messages": []}))
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::BAD_GATEWAY);
        assert!(err.to_string().contains("quarantined"));
    }

    // Embeddings on mock-8081 still works cleanly
    let emb = router
        .embeddings(Some("mock-8081"), json!({"input": "hello"}))
        .await
        .unwrap();
    assert_eq!(emb.status, StatusCode::OK);

    // 3. GeminiProvider zero-token /v1beta/models probe & native :generateContent images
    let chat_hits = Arc::new(AtomicUsize::new(0));
    let models_hits = Arc::new(AtomicUsize::new(0));
    let image_hits = Arc::new(AtomicUsize::new(0));

    let ch = chat_hits.clone();
    let mh = models_hits.clone();
    let ih = image_hits.clone();

    let gemini_app = Router::new()
        .route(
            "/v1beta/models",
            get(move |headers: HeaderMap| {
                mh.fetch_add(1, Ordering::SeqCst);
                async move {
                    assert_eq!(
                        headers.get("x-goog-api-key").and_then(|v| v.to_str().ok()),
                        Some("gem-key-1")
                    );
                    Json(json!({ "models": [] }))
                }
            }),
        )
        .route(
            "/v1beta/openai/chat/completions",
            post(move || {
                ch.fetch_add(1, Ordering::SeqCst);
                async { Json(json!({ "choices": [] })) }
            }),
        )
        .route(
            "/v1beta/models/gemini-2.5-flash-image:generateContent",
            post(move |headers: HeaderMap, Json(body): Json<Value>| {
                ih.fetch_add(1, Ordering::SeqCst);
                async move {
                    assert_eq!(
                        headers.get("x-goog-api-key").and_then(|v| v.to_str().ok()),
                        Some("gem-key-1")
                    );
                    assert_eq!(
                        body["generationConfig"]["responseModalities"],
                        json!(["TEXT", "IMAGE"])
                    );
                    Json(json!({ "candidates": [{ "content": { "parts": [{ "text": "ok" }] } }] }))
                }
            }),
        );

    let gem_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gem_addr = gem_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(gem_listener, gemini_app).await;
    });

    let gemini = GeminiProvider::with_base_url(
        format!("http://{gem_addr}"),
        "gemini-2.5-flash-image",
        vec![SecretString::new("gem-key-1")],
        ProviderCaps {
            supports_chat: true,
            supports_embeddings: true,
            supports_images: true,
            supports_tools: true,
        },
        Duration::from_secs(60),
    );

    gemini.probe_models().await.unwrap();
    assert_eq!(models_hits.load(Ordering::SeqCst), 1);
    assert_eq!(chat_hits.load(Ordering::SeqCst), 0);

    let img_resp = gemini
        .images(&json!({ "prompt": "a clean diagram" }), 0)
        .await
        .unwrap();
    assert_eq!(img_resp.status, StatusCode::OK);
    assert_eq!(image_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn mock_stream_chunk_idle_timeout_under_paused_time() {
    let caps = ProviderCaps {
        supports_chat: true,
        supports_embeddings: false,
        supports_images: false,
        supports_tools: false,
    };
    let mock = Arc::new(MockProvider::new(
        MockBehavior::StallAfterFirstChunk {
            first: Bytes::from_static(b"data: first\n\n"),
            stall: Duration::from_secs(120),
        },
        caps,
        1,
        Duration::from_secs(60),
    ));
    let router = TierRouter::empty();
    router
        .insert_tier(TierEntry::new(
            "stall-tier",
            "stall-tier",
            ProviderBackend::Mock(mock),
            false,
        ))
        .await;

    let req_id = "req-stall-paused";
    let mut stream = router
        .chat_stream(Some("stall-tier"), json!({"messages": []}), req_id)
        .await
        .unwrap();

    // Chunk 1 arrives immediately byte-for-byte
    let c1 = stream.next().await.unwrap().unwrap();
    assert_eq!(c1.as_ref(), b"data: first\n\n");

    // Chunk 2 stalls beyond 60s -> yields TimedOut
    let c2 = stream.next().await.unwrap();
    let err = c2.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);

    let stats = router.accumulator.get(req_id).unwrap();
    assert_eq!(stats.chunks, 1);
    assert!(stats.finished);
    assert!(stats.error.is_some());
}

#[tokio::test]
async fn openai_compat_zero_remarshal_sse_and_chunk_idle_timeout() {
    let raw_chunk = Bytes::from_static(b"data: {\"keep_key\":123,\"raw\":true}\n\n");
    let raw_clone = raw_chunk.clone();

    let sse_app = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let chunk = raw_clone.clone();
            async move {
                let first =
                    futures_util::stream::once(async move { Ok::<Bytes, std::io::Error>(chunk) });
                let rest = futures_util::stream::pending::<Result<Bytes, std::io::Error>>();
                let combined = first.chain(rest);
                (
                    [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                    Body::from_stream(combined),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, sse_app).await;
    });

    let compat = OpenAiCompatProvider::new(
        format!("http://{addr}"),
        "raw-sse",
        Vec::new(),
        ProviderCaps::default(),
        Duration::from_millis(80),
    );
    let mut stream = compat
        .chat_stream(
            &ChatRequest {
                model: "raw-sse".into(),
                stream: true,
                body: json!({ "messages": [] }),
            },
            0,
        )
        .await
        .unwrap();

    let c1 = stream.next().await.unwrap().unwrap();
    assert_eq!(c1, raw_chunk);

    let c2 = stream.next().await.unwrap();
    assert_eq!(c2.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
}

#[tokio::test]
async fn non_blocking_dispatch_get_empty_body_auth_strip_and_lan_ip_strip() {
    let (store, _guard) = open_temp_store();
    let repo = NodeRepo::new(store.clone());
    let registry = Arc::new(NodeRegistry::new(repo));
    let dispatcher = Dispatcher::new(registry.clone());

    // Slow node (400ms delay)
    let slow_started = Arc::new(tokio::sync::Notify::new());
    let slow_started_srv = slow_started.clone();
    let slow_app = Router::new().route(
        "/slow",
        any(move || {
            let n = slow_started_srv.clone();
            async move {
                n.notify_one();
                tokio::time::sleep(Duration::from_millis(400)).await;
                (StatusCode::OK, "slow-ok")
            }
        }),
    );
    let slow_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow_addr = slow_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(slow_listener, slow_app).await;
    });

    // Fast node (echoes method, header checks, body_len)
    let fast_app = Router::new().route(
        "/fast",
        any(
            |method: axum::http::Method, headers: HeaderMap, body: Bytes| async move {
                let has_auth = headers.contains_key(axum::http::header::AUTHORIZATION);
                let x_trace = headers
                    .get("x-trace")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                Json(json!({
                    "method": method.as_str(),
                    "has_auth": has_auth,
                    "x_trace": x_trace,
                    "body_len": body.len(),
                }))
            },
        ),
    );
    let fast_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fast_addr = fast_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(fast_listener, fast_app).await;
    });

    registry
        .register(NodeInfo {
            node_id: "node-slow".into(),
            name: "Slow Node".into(),
            capabilities: vec!["heavy".into()],
            transport: NodeTransport::DirectHttp {
                base_url: format!("http://{slow_addr}"),
            },
            max_concurrency: 2,
            last_seen: 100,
        })
        .await
        .unwrap();

    registry
        .register(NodeInfo {
            node_id: "node-fast".into(),
            name: "Fast Node".into(),
            capabilities: vec!["fast".into()],
            transport: NodeTransport::DirectHttp {
                base_url: format!("http://{fast_addr}"),
            },
            max_concurrency: 4,
            last_seen: 101,
        })
        .await
        .unwrap();

    // Dummy private LAN node verifying list_public() strips 10.0.0.x & base_url
    registry
        .register(NodeInfo {
            node_id: "node-lan".into(),
            name: "LAN Node".into(),
            capabilities: vec!["gpu".into()],
            transport: NodeTransport::DirectHttp {
                base_url: "http://10.0.0.5:9000".into(),
            },
            max_concurrency: 2,
            last_seen: 102,
        })
        .await
        .unwrap();

    let public_json = serde_json::to_string(&registry.list_public().await).unwrap();
    assert!(!public_json.contains("10.0.0."));
    assert!(!public_json.contains("127.0.0.1"));
    assert!(!public_json.contains("base_url"));

    // Launch slow dispatch on a spawned task and wait until it is in flight on the server,
    // then dispatch concurrently to fast node.
    let dispatcher = Arc::new(dispatcher);
    let d_slow = dispatcher.clone();
    let slow_handle = tokio::spawn(async move {
        d_slow
            .forward(
                "node-slow",
                DispatchRequest {
                    method: "GET".into(),
                    path: "/slow".into(),
                    headers: Vec::new(),
                    body: None,
                    timeout: Duration::from_secs(5),
                },
            )
            .await
    });
    slow_started.notified().await;

    let fast_start = Instant::now();
    let fast_resp = dispatcher
        .forward(
            "node-fast",
            DispatchRequest {
                method: "GET".into(),
                path: "/fast".into(),
                headers: vec![
                    ("Authorization".into(), "Bearer hub-secret".into()),
                    ("X-Trace".into(), "ok".into()),
                ],
                body: Some(Bytes::from_static(b"drop-me")),
                timeout: Duration::from_secs(5),
            },
        )
        .await
        .unwrap();
    let fast_elapsed = fast_start.elapsed();
    assert!(
        fast_elapsed < Duration::from_millis(100),
        "fast dispatch blocked: {fast_elapsed:?}"
    );
    assert!(
        !slow_handle.is_finished(),
        "slow dispatch should still be in flight"
    );
    assert_eq!(fast_resp.status, 200);
    let echo: Value = serde_json::from_slice(&fast_resp.body).unwrap();
    assert_eq!(echo["method"], "GET");
    assert_eq!(echo["has_auth"], false);
    assert_eq!(echo["x_trace"], "ok");
    assert_eq!(echo["body_len"], 0);

    let slow_resp = slow_handle.await.unwrap().unwrap();
    assert_eq!(slow_resp.status, 200);

    // Hydrate into a fresh NodeRegistry backed by the same RedbStore
    let hydrated = NodeRegistry::new(NodeRepo::new(store));
    let count = hydrated.hydrate_from_store().await.unwrap();
    assert_eq!(count, 3);
    assert!(hydrated.get("node-fast").is_some());
    assert!(hydrated.get("node-lan").is_some());
}
