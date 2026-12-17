use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Bytes;
use axum::extract::{RawQuery, State, WebSocketUpgrade};
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tower::ServiceExt;
use uuid::Uuid;

use grandkeep_server::auth::github::{
    GithubClaim, GithubDeliveryStatus, claim_github_delivery, finish_github_delivery,
    verify_github_signature,
};
use grandkeep_server::auth::keyring::Keyring;
use grandkeep_server::auth::middleware::{AuthService, handle_mint_token, handle_mint_ws_ticket};
use grandkeep_server::auth::tickets::{WS_TICKET_SUBPROTOCOL_PREFIX, redeem_ws_ticket};
use grandkeep_server::auth::tokens::{Audience, Claims, mint_token};
use grandkeep_server::error::RouterError;
use grandkeep_server::secret::{SecretBundle, SecretBytes, SecretString, parse_signing_keys};
use grandkeep_server::store::Store;
use grandkeep_server::store::redb_store::RedbStore;
use grandkeep_server::store::repos::ReplayRepo;
use grandkeep_server::util::{hex_encode, now_unix_secs};

struct TempDbGuard(PathBuf);

impl Drop for TempDbGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[derive(Clone)]
struct TestAppState {
    auth: Arc<AuthService>,
    gh_processed_count: Arc<AtomicUsize>,
    fail_next_gh: Arc<AtomicUsize>,
}

fn test_secrets() -> SecretBundle {
    SecretBundle {
        signing_keys: parse_signing_keys("v2:secret-key-v2,v1:secret-key-v1").unwrap(),
        srevar_bootstrap: SecretString::new("bootstrap-srevar-secret"),
        v1_gateway_key: Some(SecretString::new("static-v1-gateway-secret")),
        webhook_hmac: Some(SecretBytes::new(b"github-webhook-secret".to_vec())),
        cloud_relay_token: None,
        gemini_keys: Vec::new(),
    }
}

fn make_auth_service(strict_v1_auth: bool, v1_static_rpm: u32) -> (Arc<AuthService>, TempDbGuard) {
    let path = std::env::temp_dir().join(format!("grandkeep-auth-{}.redb", Uuid::new_v4()));
    let guard = TempDbGuard(path.clone());
    let store = Arc::new(Store::Redb(RedbStore::open(&path).unwrap()));
    let replay = ReplayRepo::new(store);
    let auth = Arc::new(
        AuthService::new(
            &test_secrets(),
            replay,
            vec!["https://app.grandkeep.local".to_string()],
            strict_v1_auth,
            false,
            v1_static_rpm,
        )
        .unwrap(),
    );
    (auth, guard)
}

fn build_test_router(state: TestAppState) -> Router {
    let auth = state.auth.clone();
    Router::new()
        .route(
            "/auth/token",
            post(handle_mint_token).with_state(auth.clone()),
        )
        .route(
            "/auth/ws-ticket",
            post(handle_mint_ws_ticket).with_state(auth.clone()),
        )
        .route(
            "/v1/chat/completions",
            post(
                |State(s): State<TestAppState>, headers: HeaderMap| async move {
                    s.auth.verify_v1_request(&headers, "test-client").await?;
                    Ok::<_, RouterError>(Json(json!({ "ok": true })))
                },
            ),
        )
        .route(
            "/mcp",
            post(
                |State(s): State<TestAppState>, headers: HeaderMap| async move {
                    s.auth
                        .verify_vault_request(&headers, Audience::Mcp, Some("mcp:invoke"), true)
                        .await?;
                    Ok::<_, RouterError>(Json(json!({ "ok": true })))
                },
            ),
        )
        .route(
            "/a2a",
            post(
                |State(s): State<TestAppState>, headers: HeaderMap| async move {
                    s.auth
                        .verify_vault_request(&headers, Audience::A2a, Some("a2a:invoke"), true)
                        .await?;
                    Ok::<_, RouterError>(Json(json!({ "ok": true })))
                },
            ),
        )
        .route(
            "/dispatch",
            post(
                |State(s): State<TestAppState>, headers: HeaderMap| async move {
                    s.auth
                        .verify_vault_request(
                            &headers,
                            Audience::Dispatch,
                            Some("dispatch:invoke"),
                            true,
                        )
                        .await?;
                    Ok::<_, RouterError>(Json(json!({ "ok": true })))
                },
            ),
        )
        .route(
            "/nodes",
            get(
                |State(s): State<TestAppState>, headers: HeaderMap| async move {
                    s.auth
                        .verify_vault_request(&headers, Audience::Nodes, Some("nodes:read"), false)
                        .await?;
                    Ok::<_, RouterError>(Json(json!({ "nodes": [] })))
                },
            ),
        )
        .route(
            "/nodes/register",
            post(
                |State(s): State<TestAppState>, headers: HeaderMap| async move {
                    s.auth
                        .verify_vault_request(
                            &headers,
                            Audience::Nodes,
                            Some("nodes:register"),
                            true,
                        )
                        .await?;
                    Ok::<_, RouterError>(Json(json!({ "registered": true })))
                },
            ),
        )
        .route(
            "/api/inbox",
            get(
                |State(s): State<TestAppState>, headers: HeaderMap| async move {
                    s.auth
                        .verify_vault_request(&headers, Audience::Inbox, Some("inbox:read"), false)
                        .await?;
                    Ok::<_, RouterError>(Json(json!({ "items": [] })))
                },
            ),
        )
        .route(
            "/transfer/node-1",
            put(
                |State(s): State<TestAppState>, headers: HeaderMap| async move {
                    s.auth
                        .verify_vault_request(
                            &headers,
                            Audience::Dispatch,
                            Some("transfer:write"),
                            true,
                        )
                        .await?;
                    Ok::<_, RouterError>(Json(json!({ "transferred": true })))
                },
            ),
        )
        .route(
            "/ws/acp",
            get(
                |State(s): State<TestAppState>,
                 RawQuery(query): RawQuery,
                 headers: HeaderMap,
                 ws: WebSocketUpgrade| async move {
                    let (_meta, proto) = redeem_ws_ticket(
                        &s.auth.replay_repo,
                        &headers,
                        query.as_deref(),
                        Audience::Acp,
                        &s.auth.allowed_ws_origins,
                        true,
                        false,
                    )
                    .await?;
                    let upgrade = if let Some(p) = proto {
                        ws.protocols([p])
                    } else {
                        ws
                    };
                    Ok::<Response, RouterError>(upgrade.on_upgrade(|_socket| async {}))
                },
            ),
        )
        .route(
            "/ws/worker",
            get(
                |State(s): State<TestAppState>,
                 RawQuery(query): RawQuery,
                 headers: HeaderMap,
                 ws: WebSocketUpgrade| async move {
                    let (_meta, proto) = redeem_ws_ticket(
                        &s.auth.replay_repo,
                        &headers,
                        query.as_deref(),
                        Audience::Worker,
                        &s.auth.allowed_ws_origins,
                        false,
                        true,
                    )
                    .await?;
                    let upgrade = if let Some(p) = proto {
                        ws.protocols([p])
                    } else {
                        ws
                    };
                    Ok::<Response, RouterError>(upgrade.on_upgrade(|_socket| async {}))
                },
            ),
        )
        .route(
            "/api/webhooks/github",
            post(
                |State(s): State<TestAppState>, headers: HeaderMap, body: Bytes| async move {
                    let secret = s
                        .auth
                        .webhook_hmac()
                        .ok_or_else(|| RouterError::Internal("missing webhook secret".into()))?;
                    let sig = headers
                        .get("x-hub-signature-256")
                        .and_then(|v| v.to_str().ok());
                    verify_github_signature(secret, &body, sig)?;
                    let delivery = headers
                        .get("x-github-delivery")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    match claim_github_delivery(&s.auth.replay_repo, delivery).await? {
                        GithubClaim::DuplicateDone => Ok::<Response, RouterError>(
                            Json(json!({ "status": "duplicate_ignored" })).into_response(),
                        ),
                        GithubClaim::Proceed(ver) => {
                            if s.fail_next_gh.load(Ordering::SeqCst) > 0 {
                                s.fail_next_gh.fetch_sub(1, Ordering::SeqCst);
                                finish_github_delivery(
                                    &s.auth.replay_repo,
                                    delivery,
                                    ver,
                                    GithubDeliveryStatus::Failed,
                                )
                                .await?;
                                return Err(RouterError::Internal(
                                    "simulated handler failure".into(),
                                ));
                            }
                            s.gh_processed_count.fetch_add(1, Ordering::SeqCst);
                            finish_github_delivery(
                                &s.auth.replay_repo,
                                delivery,
                                ver,
                                GithubDeliveryStatus::Done,
                            )
                            .await?;
                            Ok(Json(json!({ "status": "processed" })).into_response())
                        }
                    }
                },
            ),
        )
        .with_state(state)
}

fn sign_custom_claims(kid_secret: &[u8], raw_claims_json: &Value) -> String {
    let payload_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(raw_claims_json).unwrap());
    let mut mac = Hmac::<Sha256>::new_from_slice(kid_secret).unwrap();
    mac.update(payload_b64.as_bytes());
    let sig_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    format!("{payload_b64}.{sig_b64}")
}

#[tokio::test]
async fn full_auth_matrix_token_states() {
    let (auth, _guard) = make_auth_service(false, 60);
    let state = TestAppState {
        auth: auth.clone(),
        gh_processed_count: Arc::new(AtomicUsize::new(0)),
        fail_next_gh: Arc::new(AtomicUsize::new(0)),
    };
    let app = build_test_router(state);

    let matrix: Vec<(&str, &str, Audience, &str)> = vec![
        ("POST", "/v1/chat/completions", Audience::V1, "llm:invoke"),
        ("POST", "/mcp", Audience::Mcp, "mcp:invoke"),
        ("POST", "/a2a", Audience::A2a, "a2a:invoke"),
        ("POST", "/dispatch", Audience::Dispatch, "dispatch:invoke"),
        ("GET", "/nodes", Audience::Nodes, "nodes:read"),
        ("POST", "/nodes/register", Audience::Nodes, "nodes:register"),
        ("GET", "/api/inbox", Audience::Inbox, "inbox:read"),
        (
            "PUT",
            "/transfer/node-1",
            Audience::Dispatch,
            "transfer:write",
        ),
    ];

    let now = now_unix_secs();

    for (method, path, aud, scope) in matrix {
        // 1. Absent auth -> 401
        let req = Request::builder()
            .method(method)
            .uri(path)
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{path} absent");

        // 2. Valid token -> 200
        let (valid_tok, _) = mint_token(
            &auth.keyring,
            "agent-a",
            aud,
            vec![scope.to_string()],
            300,
            None,
            None,
            now,
        )
        .unwrap();
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {valid_tok}"))
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{path} valid");

        // 3. Replay same jti -> 401 (both persisted & memory-cached)
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {valid_tok}"))
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::UNAUTHORIZED,
            "{path} replayed jti"
        );

        // 4. Expired (> +60s) -> 401
        let (exp_tok, _) = mint_token(
            &auth.keyring,
            "agent-a",
            aud,
            vec![scope.to_string()],
            60,
            None,
            None,
            now.saturating_sub(200),
        )
        .unwrap();
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {exp_tok}"))
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{path} expired");

        // 5. Wrong audience -> 403
        let wrong_aud = if aud == Audience::Servant {
            Audience::A2a
        } else {
            Audience::Servant
        };
        let (bad_aud_tok, _) = mint_token(
            &auth.keyring,
            "agent-a",
            wrong_aud,
            vec![scope.to_string()],
            300,
            None,
            None,
            now,
        )
        .unwrap();
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {bad_aud_tok}"))
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "{path} wrong aud");

        // 6. Wrong scope -> 403
        let (bad_scope_tok, _) = mint_token(
            &auth.keyring,
            "agent-a",
            aud,
            vec!["unrelated:scope".to_string()],
            300,
            None,
            None,
            now,
        )
        .unwrap();
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {bad_scope_tok}"))
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "{path} wrong scope");
    }

    // Mandatory kid + 15m TTL cap checks
    let missing_kid = sign_custom_claims(
        b"secret-key-v2",
        &json!({
            "sub": "a", "aud": "a2a", "scopes": ["a2a:invoke"],
            "iat": now, "nbf": now, "exp": now + 300, "jti": Uuid::new_v4().to_string()
        }),
    );
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a")
                .header("authorization", format!("Bearer {missing_kid}"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    let over_ttl = sign_custom_claims(
        b"secret-key-v2",
        &json!({
            "kid": "v2", "sub": "a", "aud": "a2a", "scopes": ["a2a:invoke"],
            "iat": now, "nbf": now, "exp": now + 901, "jti": Uuid::new_v4().to_string()
        }),
    );
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a")
                .header("authorization", format!("Bearer {over_ttl}"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn keyring_rotation_and_auth_token_mint_route() {
    let (auth, _guard) = make_auth_service(false, 60);
    let state = TestAppState {
        auth: auth.clone(),
        gh_processed_count: Arc::new(AtomicUsize::new(0)),
        fail_next_gh: Arc::new(AtomicUsize::new(0)),
    };
    let app = build_test_router(state);

    // Bootstrap mints v2 token for servant
    let req = Request::builder()
        .method("POST")
        .uri("/auth/token")
        .header("authorization", "Bearer bootstrap-srevar-secret")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(
            json!({
                "aud": "servant",
                "scopes": ["exec:session"],
                "ttl_secs": 600,
                "session_id": "sess-1"
            })
            .to_string(),
        ))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
        .await
        .unwrap();
    let minted: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(minted["kid"], "v2");

    // ttl_secs > 900 rejected
    let bad_ttl_req = Request::builder()
        .method("POST")
        .uri("/auth/token")
        .header("authorization", "Bearer bootstrap-srevar-secret")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(
            json!({ "aud": "a2a", "scopes": ["a2a:invoke"], "ttl_secs": 901 }).to_string(),
        ))
        .unwrap();
    let bad_resp = app.clone().oneshot(bad_ttl_req).await.unwrap();
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);

    // Old v1 key still verifies during rotation overlap, unknown v0 fails
    let v1_only_keyring = Keyring::new(parse_signing_keys("v1:secret-key-v1").unwrap()).unwrap();
    let (v1_tok, _) = mint_token(
        &v1_only_keyring,
        "worker-1",
        Audience::Nodes,
        vec!["nodes:read".into()],
        300,
        None,
        None,
        now_unix_secs(),
    )
    .unwrap();
    let ok_v1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/nodes")
                .header("authorization", format!("Bearer {v1_tok}"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_v1.status(), StatusCode::OK);

    let v0_keyring = Keyring::new(parse_signing_keys("v0:old-removed-secret").unwrap()).unwrap();
    let (v0_tok, _) = mint_token(
        &v0_keyring,
        "worker-1",
        Audience::Nodes,
        vec!["nodes:read".into()],
        300,
        None,
        None,
        now_unix_secs(),
    )
    .unwrap();
    let err_v0 = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/nodes")
                .header("authorization", format!("Bearer {v0_tok}"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(err_v0.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn ws_ticket_single_use_race_and_origin_cswsh() {
    let (auth, _guard) = make_auth_service(false, 60);
    let state = TestAppState {
        auth: auth.clone(),
        gh_processed_count: Arc::new(AtomicUsize::new(0)),
        fail_next_gh: Arc::new(AtomicUsize::new(0)),
    };
    let app = build_test_router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let now = now_unix_secs();
    let client = reqwest::Client::new();

    // Helper to mint a ticket over HTTP
    let mint_ticket = |aud: Audience, scope: &str| {
        let auth = auth.clone();
        let client = client.clone();
        let scope = scope.to_string();
        async move {
            let (tok, _) = mint_token(
                &auth.keyring,
                "user-1",
                aud,
                vec![scope],
                120,
                None,
                None,
                now,
            )
            .unwrap();
            let resp = client
                .post(format!("http://{addr}/auth/ws-ticket"))
                .bearer_auth(&tok)
                .json(&json!({ "aud": aud }))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let v: Value = resp.json().await.unwrap();
            v["ticket"].as_str().unwrap().to_string()
        }
    };

    // 1. 10-way concurrent ticket redemption race on /ws/worker (no Origin -> allowed for native client)
    let worker_ticket = mint_ticket(Audience::Worker, "worker:connect").await;
    let mut race_handles = Vec::new();
    for _ in 0..10 {
        let url = format!("ws://{addr}/ws/worker");
        let subproto = format!("{WS_TICKET_SUBPROTOCOL_PREFIX}{worker_ticket}");
        race_handles.push(tokio::spawn(async move {
            let mut req = url.into_client_request().unwrap();
            req.headers_mut().insert(
                "sec-websocket-protocol",
                HeaderValue::from_str(&subproto).unwrap(),
            );
            tokio_tungstenite::connect_async(req).await.is_ok()
        }));
    }
    let mut ws_winners = 0usize;
    for h in race_handles {
        if h.await.unwrap() {
            ws_winners += 1;
        }
    }
    assert_eq!(ws_winners, 1, "exactly one WS upgrade may redeem ticket");

    // 2. ?token= query parameter rejected
    let q_ticket = mint_ticket(Audience::Worker, "worker:connect").await;
    let mut q_req = format!("ws://{addr}/ws/worker?token={q_ticket}")
        .into_client_request()
        .unwrap();
    q_req.headers_mut().insert(
        "sec-websocket-protocol",
        HeaderValue::from_str(&format!("{WS_TICKET_SUBPROTOCOL_PREFIX}{q_ticket}")).unwrap(),
    );
    assert!(tokio_tungstenite::connect_async(q_req).await.is_err());

    // 3. Origin checks on /ws/acp (browser path): mismatched Origin fails, absent Origin fails, allowed Origin wins
    let acp_ticket = mint_ticket(Audience::Acp, "acp:session").await;
    let subproto = format!("{WS_TICKET_SUBPROTOCOL_PREFIX}{acp_ticket}");

    // Mismatched Origin -> rejected (does not burn ticket)
    let mut evil_req = format!("ws://{addr}/ws/acp").into_client_request().unwrap();
    evil_req
        .headers_mut()
        .insert("origin", HeaderValue::from_static("https://evil.example"));
    evil_req.headers_mut().insert(
        "sec-websocket-protocol",
        HeaderValue::from_str(&subproto).unwrap(),
    );
    assert!(tokio_tungstenite::connect_async(evil_req).await.is_err());

    // Absent Origin on browser path -> rejected (does not burn ticket)
    let mut no_origin_req = format!("ws://{addr}/ws/acp").into_client_request().unwrap();
    no_origin_req.headers_mut().insert(
        "sec-websocket-protocol",
        HeaderValue::from_str(&subproto).unwrap(),
    );
    assert!(
        tokio_tungstenite::connect_async(no_origin_req)
            .await
            .is_err()
    );

    // Allowed Origin -> succeeds and consumes ticket
    let mut ok_req = format!("ws://{addr}/ws/acp").into_client_request().unwrap();
    ok_req.headers_mut().insert(
        "origin",
        HeaderValue::from_static("https://app.grandkeep.local"),
    );
    ok_req.headers_mut().insert(
        "sec-websocket-protocol",
        HeaderValue::from_str(&subproto).unwrap(),
    );
    let (_, resp) = tokio_tungstenite::connect_async(ok_req)
        .await
        .expect("allowed origin should upgrade");
    assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);

    // Ensure type reference check doesn't complain if Claims unused
    let _: Option<Claims> = None;
}

#[tokio::test]
async fn v1_static_key_fallback_rate_limit_and_strict_mode() {
    // Non-strict mode allows static key up to RPM capacity then rate-limits (429)
    let (auth, _guard) = make_auth_service(false, 2);
    let state = TestAppState {
        auth,
        gh_processed_count: Arc::new(AtomicUsize::new(0)),
        fail_next_gh: Arc::new(AtomicUsize::new(0)),
    };
    let app = build_test_router(state);

    for expected in [
        StatusCode::OK,
        StatusCode::OK,
        StatusCode::TOO_MANY_REQUESTS,
    ] {
        let req = Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("authorization", "Bearer static-v1-gateway-secret")
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), expected);
    }

    // Strict mode disables static key completely
    let (strict_auth, _guard2) = make_auth_service(true, 100);
    let strict_app = build_test_router(TestAppState {
        auth: strict_auth,
        gh_processed_count: Arc::new(AtomicUsize::new(0)),
        fail_next_gh: Arc::new(AtomicUsize::new(0)),
    });
    let req = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("authorization", "Bearer static-v1-gateway-secret")
        .body(axum::body::Body::empty())
        .unwrap();
    let resp = strict_app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn github_webhook_hmac_and_delivery_retry_vs_replay() {
    let (auth, _guard) = make_auth_service(false, 60);
    let processed = Arc::new(AtomicUsize::new(0));
    let fail_next = Arc::new(AtomicUsize::new(1)); // First attempt fails
    let app = build_test_router(TestAppState {
        auth,
        gh_processed_count: processed.clone(),
        fail_next_gh: fail_next,
    });

    let body = br#"{"action":"opened","number":42}"#;
    let mut mac = Hmac::<Sha256>::new_from_slice(b"github-webhook-secret").unwrap();
    mac.update(body);
    let valid_sig = format!("sha256={}", hex_encode(&mac.finalize().into_bytes()));

    // 1. Bad HMAC -> 401
    let bad_req = Request::builder()
        .method("POST")
        .uri("/api/webhooks/github")
        .header("x-github-delivery", "deliv-1")
        .header("x-hub-signature-256", "sha256=deadbeef")
        .body(axum::body::Body::from(body.as_slice()))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(bad_req).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );

    // 2. First delivery attempt fails (500) -> marks status = failed
    let req1 = Request::builder()
        .method("POST")
        .uri("/api/webhooks/github")
        .header("x-github-delivery", "deliv-1")
        .header("x-hub-signature-256", &valid_sig)
        .body(axum::body::Body::from(body.as_slice()))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(req1).await.unwrap().status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(processed.load(Ordering::SeqCst), 0);

    // 3. GitHub redelivery with exact same GUID succeeds -> status = done
    let req2 = Request::builder()
        .method("POST")
        .uri("/api/webhooks/github")
        .header("x-github-delivery", "deliv-1")
        .header("x-hub-signature-256", &valid_sig)
        .body(axum::body::Body::from(body.as_slice()))
        .unwrap();
    let resp2 = app.clone().oneshot(req2).await.unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);
    let b2 = axum::body::to_bytes(resp2.into_body(), 4096).await.unwrap();
    let v2: Value = serde_json::from_slice(&b2).unwrap();
    assert_eq!(v2["status"], "processed");
    assert_eq!(processed.load(Ordering::SeqCst), 1);

    // 4. Replay after done -> ignored without re-processing
    let req3 = Request::builder()
        .method("POST")
        .uri("/api/webhooks/github")
        .header("x-github-delivery", "deliv-1")
        .header("x-hub-signature-256", &valid_sig)
        .body(axum::body::Body::from(body.as_slice()))
        .unwrap();
    let resp3 = app.oneshot(req3).await.unwrap();
    assert_eq!(resp3.status(), StatusCode::OK);
    let b3 = axum::body::to_bytes(resp3.into_body(), 4096).await.unwrap();
    let v3: Value = serde_json::from_slice(&b3).unwrap();
    assert_eq!(v3["status"], "duplicate_ignored");
    assert_eq!(processed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn all_nine_audiences_and_scopes_matrix() {
    let (auth, _guard) = make_auth_service(true, 60);
    let now = now_unix_secs();

    let cases: &[(Audience, &str, Audience)] = &[
        (Audience::V1, "llm:invoke", Audience::A2a),
        (Audience::A2a, "a2a:invoke", Audience::Mcp),
        (Audience::Mcp, "mcp:invoke", Audience::Acp),
        (Audience::Acp, "acp:ws", Audience::Worker),
        (Audience::Worker, "worker:connect", Audience::Dispatch),
        (Audience::Dispatch, "dispatch:invoke", Audience::Nodes),
        (Audience::Nodes, "nodes:register", Audience::Inbox),
        (Audience::Inbox, "inbox:write", Audience::Servant),
        (Audience::Servant, "exec:session", Audience::V1),
    ];

    for &(aud, scope, wrong_aud) in cases {
        // 1. Valid audience + required scope -> succeeds
        let (good_tok, _) = mint_token(
            &auth.keyring,
            "matrix-caller",
            aud,
            vec![scope.to_string()],
            300,
            None,
            None,
            now,
        )
        .unwrap();
        let mut h_good = HeaderMap::new();
        h_good.insert(
            axum::http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {good_tok}")).unwrap(),
        );
        let verified = auth
            .verify_vault_request(&h_good, aud, Some(scope), true)
            .await
            .unwrap();
        assert_eq!(verified.aud, aud);

        // 2. Wrong audience -> 403 Forbidden
        let (wrong_aud_tok, _) = mint_token(
            &auth.keyring,
            "matrix-caller",
            wrong_aud,
            vec![scope.to_string()],
            300,
            None,
            None,
            now,
        )
        .unwrap();
        let mut h_wrong_aud = HeaderMap::new();
        h_wrong_aud.insert(
            axum::http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {wrong_aud_tok}")).unwrap(),
        );
        let err_aud = auth
            .verify_vault_request(&h_wrong_aud, aud, Some(scope), false)
            .await
            .unwrap_err();
        assert_eq!(err_aud.status_code(), StatusCode::FORBIDDEN);

        // 3. Correct audience, missing required scope -> 403 Forbidden
        let (missing_scope_tok, _) = mint_token(
            &auth.keyring,
            "matrix-caller",
            aud,
            vec!["unrelated:scope".to_string()],
            300,
            None,
            None,
            now,
        )
        .unwrap();
        let mut h_missing_scope = HeaderMap::new();
        h_missing_scope.insert(
            axum::http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {missing_scope_tok}")).unwrap(),
        );
        let err_scope = auth
            .verify_vault_request(&h_missing_scope, aud, Some(scope), false)
            .await
            .unwrap_err();
        assert_eq!(err_scope.status_code(), StatusCode::FORBIDDEN);
    }
}
