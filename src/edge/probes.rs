use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde_json::json;

use crate::edge::shutdown::ShutdownCoordinator;
use crate::telemetry::BuildInfo;

/// Liveness probe (`GET /healthz`): returns `200 OK` with `{"status":"ok"}`.
pub async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

/// Readiness probe (`GET /readyz`): returns `200 OK` while ready, or `503 Service Unavailable`
/// once shutdown draining has started.
pub async fn readyz(State(shutdown): State<ShutdownCoordinator>) -> impl IntoResponse {
    if shutdown.is_ready() {
        (StatusCode::OK, Json(json!({ "status": "ready" })))
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "draining" })),
        )
    }
}

/// Build metadata endpoint (`GET /version`): returns `200 OK` JSON of `BuildInfo`.
pub async fn version(State(info): State<BuildInfo>) -> impl IntoResponse {
    (StatusCode::OK, Json(info))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::Router;
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::get;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    use super::*;
    use crate::config::Profile;

    #[tokio::test]
    async fn healthz_returns_ok_json() {
        let app = Router::new().route("/healthz", get(healthz));
        let res = app
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(res.status(), StatusCode::OK);
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body, json!({ "status": "ok" }));
    }

    #[tokio::test]
    async fn readyz_flips_from_ready_to_draining_on_shutdown() {
        let shutdown = ShutdownCoordinator::new(Duration::from_secs(8));
        let app = Router::new()
            .route("/readyz", get(readyz))
            .with_state(shutdown.clone());

        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body, json!({ "status": "ready" }));

        shutdown.trigger_shutdown();

        let res = app
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body, json!({ "status": "draining" }));
    }

    #[tokio::test]
    async fn version_returns_build_info_json() {
        let info = BuildInfo::for_profile(Profile::Local);
        let app = Router::new()
            .route("/version", get(version))
            .with_state(info);

        let res = app
            .oneshot(
                Request::builder()
                    .uri("/version")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(res.status(), StatusCode::OK);
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["name"], "grandkeep-server");
        assert_eq!(body["profile"], "local");
        assert_eq!(body["mcp_protocol"], "2025-03-26");
    }
}
