use std::sync::Arc;

use axum::Router;
use axum::extract::{DefaultBodyLimit, FromRef};
use axum::routing::{get, post};
use tokio::net::TcpListener;
use tower_http::limit::RequestBodyLimitLayer;

use crate::auth::{AuthService, handle_mint_token, handle_mint_ws_ticket};
use crate::edge::limits::{CONTROL_BODY_LIMIT, V1_BODY_LIMIT, apply_edge_layers};
use crate::edge::probes::{healthz, readyz, version};
use crate::edge::shutdown::ShutdownCoordinator;
use crate::error::AppError;
use crate::telemetry::BuildInfo;

pub mod limits;
pub mod probes;
pub mod shutdown;
pub mod sse;

#[derive(Clone)]
pub struct EdgeState {
    pub auth: Arc<AuthService>,
    pub shutdown: ShutdownCoordinator,
    pub build_info: BuildInfo,
}

impl FromRef<EdgeState> for Arc<AuthService> {
    fn from_ref(state: &EdgeState) -> Self {
        state.auth.clone()
    }
}

impl FromRef<EdgeState> for ShutdownCoordinator {
    fn from_ref(state: &EdgeState) -> Self {
        state.shutdown.clone()
    }
}

impl FromRef<EdgeState> for BuildInfo {
    fn from_ref(state: &EdgeState) -> Self {
        state.build_info.clone()
    }
}

pub fn build_core_router(
    state: EdgeState,
    allowed_cors_origins: &[String],
    extra_control_routes: Option<Router>,
    extra_v1_routes: Option<Router>,
    extra_transfer_routes: Option<Router>,
) -> Router {
    let probes = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/version", get(version))
        .with_state(state.clone());

    let mut control = Router::new()
        .route("/auth/token", post(handle_mint_token))
        .route("/auth/ws-ticket", post(handle_mint_ws_ticket))
        .with_state(state.auth);

    if let Some(extra) = extra_control_routes {
        control = control.merge(extra);
    }
    let control = control
        .layer(DefaultBodyLimit::max(CONTROL_BODY_LIMIT))
        .layer(RequestBodyLimitLayer::new(CONTROL_BODY_LIMIT));

    let mut app = Router::new().merge(probes).merge(control);

    if let Some(v1) = extra_v1_routes {
        let v1_bounded = v1
            .layer(DefaultBodyLimit::max(V1_BODY_LIMIT))
            .layer(RequestBodyLimitLayer::new(V1_BODY_LIMIT));
        app = app.merge(v1_bounded);
    }

    if let Some(transfer) = extra_transfer_routes {
        let transfer_streamed = transfer.layer(DefaultBodyLimit::disable());
        app = app.merge(transfer_streamed);
    }

    apply_edge_layers(app, allowed_cors_origins)
}

pub async fn serve(
    listener: TcpListener,
    router: Router,
    shutdown: ShutdownCoordinator,
) -> Result<(), AppError> {
    let budget = shutdown.drain_budget();
    let cancel = shutdown.long_poll_token();

    let server = axum::serve(listener, router).with_graceful_shutdown(async move {
        cancel.cancelled().await;
    });

    match tokio::time::timeout(budget, server).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(AppError::Io(e)),
        Err(_) => {
            tracing::warn!(
                drain_secs = budget.as_secs(),
                "HTTP drain budget elapsed; exiting before SIGKILL"
            );
            Ok(())
        }
    }
}
