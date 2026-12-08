//! Single SIGINT handler — replaces duplicate handlers in `server.rs` and `bootstrap.rs`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::watch;

use crate::services::redis::RedisService;

/// Graceful shutdown handle — shared between the gRPC server and the worker.
///
/// The atomic flag is kept for the scheduler loop (and for tests that flip it
/// directly). The `watch` channel lets Tonic's `serve_with_shutdown` wake up
/// instantly instead of polling every 100 ms.
pub struct Shutdown {
    flag: Arc<AtomicBool>,
    tx: watch::Sender<bool>,
}

impl Shutdown {
    /// Install a single SIGINT handler that flips the shutdown flag and
    /// notifies watchers. It intentionally does **not** delete running
    /// leases: the server must await the worker's drain phase first.
    pub fn install(_redis: Arc<RedisService>) -> Arc<Self> {
        let flag = Arc::new(AtomicBool::new(false));
        let (tx, _rx) = watch::channel(false);

        let shutdown_flag = flag.clone();
        let tx_signal = tx.clone();
        tokio::spawn(async move {
            tokio::signal::ctrl_c().await.ok();
            tracing::warn!("SIGINT received, shutting down server and worker...");
            shutdown_flag.store(true, Ordering::SeqCst);
            let _ = tx_signal.send(true);
        });

        Arc::new(Self { flag, tx })
    }

    /// Returns `true` if shutdown has been requested.
    pub fn is_shutdown(&self) -> bool {
        self.flag.load(Ordering::Relaxed)
    }

    /// Returns a clone of the shutdown flag for use in async contexts.
    pub fn flag(&self) -> Arc<AtomicBool> {
        self.flag.clone()
    }

    /// Watch receiver that resolves when shutdown is requested.
    pub fn subscribe(&self) -> watch::Receiver<bool> {
        self.tx.subscribe()
    }

    /// Request shutdown programmatically and notify watchers.
    pub fn trigger(&self) {
        self.flag.store(true, Ordering::SeqCst);
        let _ = self.tx.send(true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn trigger_flips_flag_and_watch() {
        // `RedisService::new` does not connect eagerly, so this is safe
        // without a Redis server.
        let redis =
            Arc::new(RedisService::new("redis://127.0.0.1:1", 60, 3, vec![5]).expect("client"));
        let shutdown = Shutdown::install(redis);
        let mut rx = shutdown.subscribe();
        assert!(!shutdown.is_shutdown());
        assert!(!*rx.borrow_and_update());

        shutdown.trigger();
        assert!(shutdown.is_shutdown());
        rx.wait_for(|requested| *requested)
            .await
            .expect("watch notification");
    }
}
