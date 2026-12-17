use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Bytes;
use axum::extract::WebSocketUpgrade;
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes};
use axum::http::StatusCode;
use axum::routing::{get, post};
use futures_util::StreamExt;
use serde_json::Value;
use tokio::net::TcpListener;
use uuid::Uuid;

use grandkeep_server::auth::AuthService;
use grandkeep_server::config::Profile;
use grandkeep_server::edge::limits::{CONTROL_BODY_LIMIT, V1_BODY_LIMIT};
use grandkeep_server::edge::shutdown::ShutdownCoordinator;
use grandkeep_server::edge::{EdgeState, build_core_router, serve};
use grandkeep_server::secret::{SecretBundle, SecretString, parse_signing_keys};
use grandkeep_server::store::Store;
use grandkeep_server::store::redb_store::RedbStore;
use grandkeep_server::store::repos::ReplayRepo;
use grandkeep_server::telemetry::BuildInfo;

struct TempDbGuard(PathBuf);

impl Drop for TempDbGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn make_edge_state(drain_budget: Duration) -> (EdgeState, TempDbGuard) {
    let path = std::env::temp_dir().join(format!("grandkeep-edge-{}.redb", Uuid::new_v4()));
    let guard = TempDbGuard(path.clone());
    let store = Arc::new(Store::Redb(RedbStore::open(&path).unwrap()));
    let secrets = SecretBundle {
        signing_keys: parse_signing_keys("v1:edge-test-secret").unwrap(),
        srevar_bootstrap: SecretString::new("edge-bootstrap"),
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
    let shutdown = ShutdownCoordinator::new(drain_budget);
    let build_info = BuildInfo::for_profile(Profile::Cloud);
    (
        EdgeState {
            auth,
            shutdown,
            build_info,
        },
        guard,
    )
}

#[tokio::test]
async fn sse_integration_headers_and_keepalive() {
    use futures_util::stream;
    use grandkeep_server::edge::sse::raw_sse_response;
    use std::convert::Infallible;

    let (state, _guard) = make_edge_state(Duration::from_secs(8));
    let cancel = state.shutdown.long_poll_token();

    let extra_v1 = Router::new().route(
        "/v1/sse-test",
        get(move || {
            let token = cancel.clone();
            async move {
                let upstream = stream::pending::<Result<Bytes, Infallible>>();
                raw_sse_response(upstream, token, Duration::from_millis(40))
            }
        }),
    );

    let router = build_core_router(state.clone(), &[], None, Some(extra_v1), None);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let shutdown_srv = state.shutdown.clone();
    let server_handle = tokio::spawn(async move { serve(listener, router, shutdown_srv).await });

    let client = reqwest::Client::new();
    let mut resp = client
        .get(format!("http://{addr}/v1/sse-test"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("cache-control").unwrap(), "no-cache");
    assert_eq!(resp.headers().get("x-accel-buffering").unwrap(), "no");

    let chunk = tokio::time::timeout(Duration::from_secs(1), resp.chunk())
        .await
        .expect("keepalive chunk arrived")
        .unwrap()
        .unwrap();
    assert_eq!(chunk.as_ref(), b": keepalive\n\n");

    state.shutdown.trigger_shutdown();
    let _ = server_handle.await;
}

#[tokio::test]
async fn sigterm_full_drain_cycle_and_body_limits() {
    use axum::body::Body;
    use axum::http::Request;
    use axum::response::IntoResponse;

    let (state, _guard) = make_edge_state(Duration::from_secs(8));
    let shutdown = state.shutdown.clone();

    let lp_cancel = shutdown.long_poll_token();
    let ws_coord = shutdown.clone();
    let inflight_started = Arc::new(tokio::sync::Notify::new());
    let inflight_started_srv = inflight_started.clone();

    let extra_control = Router::new()
        .route(
            "/test/longpoll",
            get(move || {
                let token = lp_cancel.clone();
                async move {
                    token.cancelled().await;
                    (StatusCode::OK, "aborted")
                }
            }),
        )
        .route(
            "/test/inflight",
            get(move || {
                let notify = inflight_started_srv.clone();
                async move {
                    notify.notify_one();
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    (StatusCode::OK, "drained")
                }
            }),
        )
        .route(
            "/test/control-echo",
            post(|body: Bytes| async move { format!("{}", body.len()) }),
        )
        .route(
            "/test/ws",
            get(move |ws: WebSocketUpgrade| {
                let mut rx = ws_coord.subscribe_ws_close();
                async move {
                    ws.on_upgrade(move |mut socket| async move {
                        let _ = rx.recv().await;
                        let _ = socket
                            .send(Message::Close(Some(CloseFrame {
                                code: 1001,
                                reason: Utf8Bytes::from_static("server draining"),
                            })))
                            .await;
                    })
                }
            }),
        );

    let extra_v1 = Router::new().route(
        "/v1/echo",
        post(|body: Bytes| async move { (StatusCode::OK, format!("{}", body.len())) }),
    );
    let extra_transfer = Router::new().route(
        "/transfer/echo",
        post(|body: Bytes| async move { (StatusCode::OK, format!("{}", body.len())) }),
    );

    let router = build_core_router(
        state,
        &[],
        Some(extra_control),
        Some(extra_v1),
        Some(extra_transfer),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let shutdown_srv = shutdown.clone();
    let router_probe = router.clone();
    let server_handle = tokio::spawn(async move { serve(listener, router, shutdown_srv).await });

    let client = reqwest::Client::new();
    assert_eq!(
        client
            .get(format!("http://{addr}/healthz"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .get(format!("http://{addr}/readyz"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let ver: Value = client
        .get(format!("http://{addr}/version"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ver["mcp_protocol"], "2025-03-26");

    // Body limit assertions:
    // Control route rejects 2 MiB + 1B with 413 Payload Too Large
    let over_control = vec![b'a'; CONTROL_BODY_LIMIT + 1];
    let resp_413 = client
        .post(format!("http://{addr}/test/control-echo"))
        .body(over_control)
        .send()
        .await
        .unwrap();
    assert_eq!(resp_413.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // /v1/echo accepts 5 MiB (< 10 MiB limit) and rejects 10 MiB + 1B
    let five_mib = vec![b'b'; 5 * 1024 * 1024];
    let resp_5m = client
        .post(format!("http://{addr}/v1/echo"))
        .body(five_mib)
        .send()
        .await
        .unwrap();
    assert_eq!(resp_5m.status(), StatusCode::OK);

    let over_v1 = vec![b'c'; V1_BODY_LIMIT + 1];
    let resp_v1_413 = client
        .post(format!("http://{addr}/v1/echo"))
        .body(over_v1)
        .send()
        .await
        .unwrap();
    assert_eq!(resp_v1_413.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // /transfer/echo disables JSON/default body cap (> 10 MiB allowed)
    let twelve_mib = vec![b'd'; 12 * 1024 * 1024];
    let resp_12m = client
        .post(format!("http://{addr}/transfer/echo"))
        .body(twelve_mib)
        .send()
        .await
        .unwrap();
    assert_eq!(resp_12m.status(), StatusCode::OK);

    // Warm pooled keepalive client cleanly, then start inflight request, long-poll, and WS
    let ready_client = reqwest::Client::builder()
        .pool_max_idle_per_host(2)
        .build()
        .unwrap();
    assert_eq!(
        ready_client
            .get(format!("http://{addr}/readyz"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let inflight_client = client.clone();
    let inflight_task = tokio::spawn(async move {
        inflight_client
            .get(format!("http://{addr}/test/inflight"))
            .send()
            .await
            .unwrap()
    });
    inflight_started.notified().await;

    let lp_client = client.clone();
    let lp_task = tokio::spawn(async move {
        lp_client
            .get(format!("http://{addr}/test/longpoll"))
            .send()
            .await
            .unwrap()
    });

    let (mut ws_stream, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/test/ws"))
        .await
        .unwrap();

    // Let long-poll connect cleanly before signaling shutdown
    tokio::time::sleep(Duration::from_millis(40)).await;
    let t0 = Instant::now();
    shutdown.trigger_shutdown();

    // /readyz immediately returns 503 (via pooled keepalive connection if still open, or router probe)
    match ready_client
        .get(format!("http://{addr}/readyz"))
        .send()
        .await
    {
        Ok(resp) => assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE),
        Err(_) => {
            use tower::Service;
            let mut svc = router_probe.into_service();
            let req = Request::get("/readyz").body(Body::empty()).unwrap();
            std::future::poll_fn(|cx| svc.poll_ready(cx)).await.unwrap();
            let resp = svc.call(req).await.unwrap().into_response();
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
    }

    // Long-poll aborted quickly (< 150ms)
    let lp_resp = lp_task.await.unwrap();
    assert_eq!(lp_resp.status(), StatusCode::OK);
    assert_eq!(lp_resp.text().await.unwrap(), "aborted");
    assert!(
        t0.elapsed() < Duration::from_millis(150),
        "long-poll took {:?} to abort",
        t0.elapsed()
    );

    // WS client receives Close(1001)
    let close_msg = ws_stream.next().await.unwrap().unwrap();
    match close_msg {
        tokio_tungstenite::tungstenite::Message::Close(Some(frame)) => {
            assert_eq!(u16::from(frame.code), 1001);
        }
        other => panic!("expected WS Close(1001), got {other:?}"),
    }

    // In-flight request drains cleanly rather than being dropped
    let inflight_resp = inflight_task.await.unwrap();
    assert_eq!(inflight_resp.status(), StatusCode::OK);
    assert_eq!(inflight_resp.text().await.unwrap(), "drained");

    // Server drains cleanly well under 2s
    let srv_res = tokio::time::timeout(Duration::from_secs(2), server_handle)
        .await
        .expect("server must finish within drain budget")
        .unwrap();
    assert!(srv_res.is_ok());
}
