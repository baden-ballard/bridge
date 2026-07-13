//! Shared shutdown signal for the main loop and the outbound worker.
//!
//! On SIGTERM, main flips `trigger` which causes the worker's `run` loop to
//! exit its sleep and stop polling. Both sides then call `drain` on their
//! in-flight work with a bounded timeout before the process exits.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

#[derive(Clone)]
pub struct ShutdownToken {
    flag: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl ShutdownToken {
    pub fn new() -> Self {
        Self {
            flag: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(Notify::new()),
        }
    }

    pub fn trigger(&self) {
        if !self.flag.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    pub fn is_triggered(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    /// Resolves as soon as `trigger` has been called.
    pub async fn wait(&self) {
        if self.is_triggered() {
            return;
        }
        self.notify.notified().await;
    }
}

impl Default for ShutdownToken {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn triggers_propagate() {
        let t = ShutdownToken::new();
        assert!(!t.is_triggered());
        let t2 = t.clone();
        let handle = tokio::spawn(async move { t2.wait().await });
        tokio::task::yield_now().await;
        t.trigger();
        handle.await.unwrap();
        assert!(t.is_triggered());
    }

    #[tokio::test]
    async fn wait_returns_immediately_if_already_triggered() {
        let t = ShutdownToken::new();
        t.trigger();
        // Must not hang
        tokio::time::timeout(std::time::Duration::from_millis(100), t.wait())
            .await
            .expect("wait should return immediately");
    }
}
