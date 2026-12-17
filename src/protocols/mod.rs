use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use axum::Router;
use dashmap::DashMap;
use serde_json::Value;
use tokio::sync::{RwLock, broadcast, watch};
use tokio_util::sync::CancellationToken;

use crate::auth::AuthService;
use crate::dispatch::Dispatcher;
use crate::dispatch::registry::NodeRegistry;
use crate::edge::shutdown::ShutdownCoordinator;
use crate::error::RouterError;
use crate::providers::tier::TierRouter;
use crate::store::repos::{InboxRepo, SessionRepo, TaskRepo};
use crate::telemetry::BuildInfo;

pub mod a2a;
pub mod acp;
pub mod inbox;
pub mod mcp;
pub mod v1;
pub mod webhooks;

/// Phase 3 seam (Slice 6 `PubSubWakeBus`) for triggering outbound Cloud -> Worker wakes.
pub trait WakePublisher: Send + Sync {
    fn publish_wake<'a>(
        &'a self,
        reason: &'a str,
        target_node: Option<&'a str>,
        payload: Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), RouterError>> + Send + 'a>>;
}

/// Phase 3 seam (Slice 7 local execution sandbox / servant runner).
pub trait RustExecRunner: Send + Sync {
    fn exec<'a>(
        &'a self,
        args: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, RouterError>> + Send + 'a>>;
}

/// Manages live A2A task broadcast streams (`message/stream`, `tasks/resubscribe`) and cancellations.
#[derive(Debug, Default)]
pub struct TaskEventHub {
    channels: DashMap<String, broadcast::Sender<Value>>,
    cancels: DashMap<String, CancellationToken>,
}

impl TaskEventHub {
    pub fn new() -> Self {
        Self {
            channels: DashMap::new(),
            cancels: DashMap::new(),
        }
    }

    pub fn subscribe(&self, task_id: &str) -> broadcast::Receiver<Value> {
        self.channels
            .entry(task_id.to_string())
            .or_insert_with(|| broadcast::channel(64).0)
            .subscribe()
    }

    pub fn publish(&self, task_id: &str, event: Value) {
        if let Some(tx) = self.channels.get(task_id) {
            let _ = tx.send(event);
        }
    }

    pub fn register_cancel(&self, task_id: &str) -> CancellationToken {
        let token = CancellationToken::new();
        self.cancels.insert(task_id.to_string(), token.clone());
        token
    }

    pub fn cancel(&self, task_id: &str) {
        if let Some(entry) = self.cancels.get(task_id) {
            entry.cancel();
        }
    }

    pub fn clear_cancel(&self, task_id: &str) {
        self.cancels.remove(task_id);
    }
}

/// Coordinates human/policy resolution of `input-required` ACP permission requests via `/api/inbox/{id}/resolve`.
#[derive(Debug, Default)]
pub struct ApprovalHub {
    waiters: DashMap<String, watch::Sender<Option<Value>>>,
}

impl ApprovalHub {
    pub fn new() -> Self {
        Self {
            waiters: DashMap::new(),
        }
    }

    pub fn register(&self, inbox_id: &str) -> watch::Receiver<Option<Value>> {
        let (tx, rx) = watch::channel(None);
        self.waiters.insert(inbox_id.to_string(), tx);
        rx
    }

    pub fn resolve(&self, inbox_id: &str, resolution: Value) {
        if let Some(tx) = self.waiters.get(inbox_id) {
            let _ = tx.send(Some(resolution));
        }
    }

    pub fn clear(&self, inbox_id: &str) {
        self.waiters.remove(inbox_id);
    }
}

#[derive(Clone)]
pub struct ProtocolState {
    pub auth: Arc<AuthService>,
    pub shutdown: ShutdownCoordinator,
    pub build_info: BuildInfo,
    pub tiers: Arc<TierRouter>,
    pub registry: Arc<NodeRegistry>,
    pub dispatcher: Arc<Dispatcher>,
    pub tasks: TaskRepo,
    pub sessions: SessionRepo,
    pub inbox: InboxRepo,
    pub mcp_stateful: bool,
    pub bot_usernames: Vec<String>,
    pub task_events: Arc<TaskEventHub>,
    pub approvals: Arc<ApprovalHub>,
    pub mailbox_tx: broadcast::Sender<String>,
    pub wake_publisher: Arc<RwLock<Option<Arc<dyn WakePublisher>>>>,
    pub rust_executor: Arc<RwLock<Option<Arc<dyn RustExecRunner>>>>,
}

impl ProtocolState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        auth: Arc<AuthService>,
        shutdown: ShutdownCoordinator,
        build_info: BuildInfo,
        tiers: Arc<TierRouter>,
        registry: Arc<NodeRegistry>,
        dispatcher: Arc<Dispatcher>,
        tasks: TaskRepo,
        sessions: SessionRepo,
        inbox: InboxRepo,
        mcp_stateful: bool,
    ) -> Self {
        let (mailbox_tx, _) = broadcast::channel(128);
        Self {
            auth,
            shutdown,
            build_info,
            tiers,
            registry,
            dispatcher,
            tasks,
            sessions,
            inbox,
            mcp_stateful,
            bot_usernames: vec![
                "grandkeep-bot".to_string(),
                "grandkeep[bot]".to_string(),
                "github-actions[bot]".to_string(),
            ],
            task_events: Arc::new(TaskEventHub::new()),
            approvals: Arc::new(ApprovalHub::new()),
            mailbox_tx,
            wake_publisher: Arc::new(RwLock::new(None)),
            rust_executor: Arc::new(RwLock::new(None)),
        }
    }
}

pub fn build_control_routes(state: ProtocolState) -> Router {
    Router::new()
        .merge(a2a::router())
        .merge(mcp::router())
        .merge(acp::router())
        .merge(webhooks::router())
        .merge(inbox::router())
        .with_state(state)
}

pub fn build_v1_routes(state: ProtocolState) -> Router {
    v1::router().with_state(state)
}

pub fn build_full_router(
    state: ProtocolState,
    allowed_cors_origins: &[String],
    extra_transfer_routes: Option<Router>,
) -> Router {
    build_full_router_with_bridge(state, allowed_cors_origins, None, extra_transfer_routes)
}

pub fn build_full_router_with_bridge(
    state: ProtocolState,
    allowed_cors_origins: &[String],
    extra_control_routes: Option<Router>,
    extra_transfer_routes: Option<Router>,
) -> Router {
    let edge_state = crate::edge::EdgeState {
        auth: state.auth.clone(),
        shutdown: state.shutdown.clone(),
        build_info: state.build_info.clone(),
    };
    let mut control = build_control_routes(state.clone());
    if let Some(extra) = extra_control_routes {
        control = control.merge(extra);
    }
    let v1 = build_v1_routes(state);
    crate::edge::build_core_router(
        edge_state,
        allowed_cors_origins,
        Some(control),
        Some(v1),
        extra_transfer_routes,
    )
}
