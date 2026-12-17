use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

/// Coordinates graceful shutdown across readiness probes, long-polling handlers,
/// WebSocket connections, and HTTP server draining.
#[derive(Debug, Clone)]
pub struct ShutdownCoordinator {
    ready: Arc<AtomicBool>,
    long_poll_cancel: CancellationToken,
    ws_close_tx: broadcast::Sender<()>,
    drain_budget: Duration,
}

impl ShutdownCoordinator {
    /// Creates a new coordinator in the ready state with the given HTTP drain budget.
    pub fn new(drain_budget: Duration) -> Self {
        let (ws_close_tx, _) = broadcast::channel(64);
        Self {
            ready: Arc::new(AtomicBool::new(true)),
            long_poll_cancel: CancellationToken::new(),
            ws_close_tx,
            drain_budget,
        }
    }

    /// Returns `true` while the server is accepting new traffic.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }

    /// Flips readiness to `false`, cancels pending long-polls/streams, and notifies
    /// active WebSocket handlers to initiate a `Close(1001)` drain.
    pub fn trigger_shutdown(&self) {
        self.ready.store(false, Ordering::SeqCst);
        self.long_poll_cancel.cancel();
        let _ = self.ws_close_tx.send(());
    }

    /// Returns a `CancellationToken` cancelled as soon as shutdown begins.
    pub fn long_poll_token(&self) -> CancellationToken {
        self.long_poll_cancel.clone()
    }

    /// Subscribes to WebSocket shutdown notifications (`()`).
    pub fn subscribe_ws_close(&self) -> broadcast::Receiver<()> {
        self.ws_close_tx.subscribe()
    }

    /// Returns the configured maximum HTTP drain duration.
    pub fn drain_budget(&self) -> Duration {
        self.drain_budget
    }

    /// Waits for `SIGINT` (`ctrl_c`) or Unix `SIGTERM`, then calls `trigger_shutdown()`.
    pub async fn wait_for_os_signal(&self) {
        let ctrl_c = async {
            if let Err(err) = tokio::signal::ctrl_c().await {
                tracing::error!(error = %err, "failed to install Ctrl+C signal handler");
                std::future::pending::<()>().await;
            }
        };

        #[cfg(unix)]
        let terminate = async {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(mut sigterm) => {
                    sigterm.recv().await;
                }
                Err(err) => {
                    tracing::error!(error = %err, "failed to install SIGTERM signal handler");
                    std::future::pending::<()>().await;
                }
            }
        };

        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();

        tokio::select! {
            _ = ctrl_c => {
                tracing::info!("received SIGINT/ctrl-c; triggering graceful shutdown");
            }
            _ = terminate => {
                tracing::info!("received SIGTERM; triggering graceful shutdown");
            }
        }

        self.trigger_shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn trigger_shutdown_updates_readiness_cancels_token_and_notifies_ws() {
        let budget = Duration::from_secs(8);
        let coordinator = ShutdownCoordinator::new(budget);
        let cloned = coordinator.clone();

        assert!(coordinator.is_ready());
        assert!(cloned.is_ready());
        assert_eq!(coordinator.drain_budget(), budget);

        let token = coordinator.long_poll_token();
        assert!(!token.is_cancelled());

        let mut ws_rx = coordinator.subscribe_ws_close();
        coordinator.trigger_shutdown();

        assert!(!coordinator.is_ready());
        assert!(!cloned.is_ready());
        assert!(token.is_cancelled());
        assert!(cloned.long_poll_token().is_cancelled());
        assert_eq!(ws_rx.recv().await, Ok(()));
    }

    #[test]
    fn trigger_shutdown_without_ws_subscribers_is_safe_and_idempotent() {
        let coordinator = ShutdownCoordinator::new(Duration::from_secs(5));
        coordinator.trigger_shutdown();
        coordinator.trigger_shutdown();

        assert!(!coordinator.is_ready());
        assert!(coordinator.long_poll_token().is_cancelled());
    }
}
