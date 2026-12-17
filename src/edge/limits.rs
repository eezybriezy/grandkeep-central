use axum::Router;
use axum::body::Body;
use axum::http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderName, HeaderValue};
use axum::http::{Method, Request};
use tower::ServiceBuilder;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tower_http::trace::{DefaultOnRequest, DefaultOnResponse, TraceLayer};
use tracing::Level;

/// Maximum request body size (`2 MiB`) for control, auth, webhook, MCP, and A2A routes.
pub const CONTROL_BODY_LIMIT: usize = 2 * 1024 * 1024;

/// Maximum request body size (`10 MiB`) for `/v1/*` multimodal LLM gateway routes.
pub const V1_BODY_LIMIT: usize = 10 * 1024 * 1024;

/// Applies edge middleware layers (`x-request-id` assignment and propagation,
/// redacted HTTP tracing, and CORS) to the given `Router`.
pub fn apply_edge_layers(router: Router, allowed_cors_origins: &[String]) -> Router {
    let cors_layer = build_cors_layer(allowed_cors_origins);

    let trace_layer = TraceLayer::new_for_http()
        .make_span_with(|req: &Request<Body>| {
            let request_id = req
                .headers()
                .get("x-request-id")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("-");
            tracing::info_span!(
                "http_request",
                method = %req.method(),
                path = %req.uri().path(),
                request_id = %request_id,
            )
        })
        .on_request(DefaultOnRequest::new().level(Level::INFO))
        .on_response(DefaultOnResponse::new().level(Level::INFO));

    router.layer(
        ServiceBuilder::new()
            .layer(SetRequestIdLayer::x_request_id(MakeRequestUuid))
            .layer(trace_layer)
            .layer(PropagateRequestIdLayer::x_request_id())
            .layer(cors_layer),
    )
}

fn build_cors_layer(allowed_cors_origins: &[String]) -> CorsLayer {
    let allow_origin = if allowed_cors_origins.iter().any(|o| o.trim() == "*") {
        AllowOrigin::any()
    } else {
        let origins: Vec<HeaderValue> = allowed_cors_origins
            .iter()
            .map(|o| o.trim())
            .filter(|o| !o.is_empty())
            .filter_map(|origin| match HeaderValue::from_str(origin) {
                Ok(val) => Some(val),
                Err(err) => {
                    tracing::warn!(origin = %origin, error = %err, "ignoring invalid CORS origin");
                    None
                }
            })
            .collect();
        AllowOrigin::list(origins)
    };

    CorsLayer::new()
        .allow_origin(allow_origin)
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([
            AUTHORIZATION,
            CONTENT_TYPE,
            ACCEPT,
            HeaderName::from_static("x-request-id"),
            HeaderName::from_static("mcp-session-id"),
            HeaderName::from_static("last-event-id"),
        ])
        .expose_headers([
            HeaderName::from_static("x-request-id"),
            HeaderName::from_static("mcp-session-id"),
        ])
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;
    use axum::http::header::{ACCESS_CONTROL_ALLOW_ORIGIN, ORIGIN};
    use axum::routing::get;
    use tower::ServiceExt;
    use uuid::Uuid;

    use super::*;

    fn test_router(origins: &[String]) -> Router {
        let router = Router::new().route("/ping", get(|| async { StatusCode::OK }));
        apply_edge_layers(router, origins)
    }

    #[tokio::test]
    async fn assigns_and_propagates_request_id() {
        let app = test_router(&[]);

        let res = app
            .clone()
            .oneshot(Request::builder().uri("/ping").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let generated = res.headers().get("x-request-id").unwrap().to_str().unwrap();
        assert!(Uuid::parse_str(generated).is_ok());

        let res = app
            .oneshot(
                Request::builder()
                    .uri("/ping")
                    .header("x-request-id", "custom-req-id-123")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.headers().get("x-request-id").unwrap(),
            "custom-req-id-123"
        );
    }

    #[tokio::test]
    async fn cors_allows_only_configured_origins() {
        let empty_app = test_router(&[]);
        let res = empty_app
            .oneshot(
                Request::builder()
                    .uri("/ping")
                    .header(ORIGIN, "https://app.example.com")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(res.headers().get(ACCESS_CONTROL_ALLOW_ORIGIN).is_none());

        let list_app = test_router(&[
            "https://app.example.com".to_string(),
            "bad\norigin".to_string(),
        ]);
        let allowed_res = list_app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/ping")
                    .header(ORIGIN, "https://app.example.com")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            allowed_res
                .headers()
                .get(ACCESS_CONTROL_ALLOW_ORIGIN)
                .unwrap(),
            "https://app.example.com"
        );

        let denied_res = list_app
            .oneshot(
                Request::builder()
                    .uri("/ping")
                    .header(ORIGIN, "https://evil.example.com")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(
            denied_res
                .headers()
                .get(ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );

        let wildcard_app = test_router(&["*".to_string()]);
        let wildcard_res = wildcard_app
            .oneshot(
                Request::builder()
                    .uri("/ping")
                    .header(ORIGIN, "https://anywhere.example.com")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            wildcard_res
                .headers()
                .get(ACCESS_CONTROL_ALLOW_ORIGIN)
                .unwrap(),
            "*"
        );
    }

    #[test]
    fn body_limit_constants_match_slice_spec() {
        assert_eq!(CONTROL_BODY_LIMIT, 2 * 1024 * 1024);
        assert_eq!(V1_BODY_LIMIT, 10 * 1024 * 1024);
    }
}
