use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use tokio::sync::RwLock;

use crate::auth::AuthService;
use crate::dispatch::registry::NodeRegistry;
use crate::edge::shutdown::ShutdownCoordinator;
use crate::protocols::WakePublisher;

pub mod frames;
pub mod longpoll;
pub mod pubsub_wake;
#[cfg(feature = "worker-tunnel")]
pub mod transfer;
#[cfg(feature = "worker-tunnel")]
pub mod tunnel;

#[derive(Clone)]
pub struct BridgeState {
    pub auth: Arc<AuthService>,
    pub shutdown: ShutdownCoordinator,
    #[cfg(feature = "worker-tunnel")]
    pub hub: Arc<tunnel::WorkerTunnelHub>,
    pub longpoll: Arc<longpoll::LongPollBroker>,
    pub wake_publisher: Arc<RwLock<Option<Arc<dyn WakePublisher>>>>,
}

impl BridgeState {
    pub fn new(
        auth: Arc<AuthService>,
        shutdown: ShutdownCoordinator,
        registry: Arc<NodeRegistry>,
        ws_idle_close: Option<Duration>,
        wake_publisher: Arc<RwLock<Option<Arc<dyn WakePublisher>>>>,
    ) -> Self {
        #[cfg(not(feature = "worker-tunnel"))]
        let _ = (registry, ws_idle_close);
        Self {
            auth,
            shutdown,
            #[cfg(feature = "worker-tunnel")]
            hub: Arc::new(tunnel::WorkerTunnelHub::new(registry, ws_idle_close)),
            longpoll: Arc::new(longpoll::LongPollBroker::new()),
            wake_publisher,
        }
    }

    pub fn control_routes(&self) -> Router {
        let lp = longpoll::router(longpoll::LongPollRouteState {
            auth: self.auth.clone(),
            shutdown: self.shutdown.clone(),
            broker: self.longpoll.clone(),
        });
        #[cfg(feature = "worker-tunnel")]
        {
            let ws = tunnel::router(tunnel::WorkerTunnelRouteState {
                auth: self.auth.clone(),
                shutdown: self.shutdown.clone(),
                hub: self.hub.clone(),
            });
            lp.merge(ws)
        }
        #[cfg(not(feature = "worker-tunnel"))]
        {
            lp
        }
    }

    pub fn transfer_routes(&self) -> Option<Router> {
        #[cfg(feature = "worker-tunnel")]
        {
            Some(transfer::router(transfer::TransferRouteState {
                auth: self.auth.clone(),
                hub: self.hub.clone(),
                wake_publisher: self.wake_publisher.clone(),
            }))
        }
        #[cfg(not(feature = "worker-tunnel"))]
        {
            None
        }
    }
}
