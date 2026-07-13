//! Fail-loud degraded-state tracker.
//!
//! Code paths that detect a broken dependency call `set(REASON)` and keep
//! retrying — they do NOT exit. When the condition clears, they call
//! `clear()`. The `/health` endpoint reads `current()` and surfaces the
//! most-recent reason so operators can see the cause.
//!
//! Only one reason at a time is tracked (latest-wins). Transitions between
//! healthy and degraded are logged (ERROR on set, INFO on clear) so
//! `bridge.log` has a grep-friendly record.

use crate::alerter::Alerter;
use std::sync::{Arc, RwLock};
use tracing::{error, info};

// -----------------------------------------------------------------------
// Reason constants. Use these when calling `set` so the string stays
// stable (operators grep the log; /health JSON consumers pattern-match).
// -----------------------------------------------------------------------

/// chat.db could not be read (missing file, permission error, SQLite error).
pub const CHAT_DB_UNREADABLE: &str = "chat_db_unreadable";

/// A configured webhook destination returned 401 or 403 after retries.
pub const WEBHOOK_AUTH_REJECTED: &str = "webhook_auth_rejected";

/// Supabase returned 401/403 on a fetch / claim / mark-delivered call.
pub const SUPABASE_AUTH_REJECTED: &str = "supabase_auth_rejected";

/// Supabase schema is missing the outbound-queue columns (pre-migration
/// deploy). Set by the outbound worker's schema probe when the consumer app
/// hasn't shipped the required columns yet.
pub const SUPABASE_SCHEMA_INCOMPATIBLE: &str = "supabase_schema_incompatible";

pub struct DegradedState {
    reason: RwLock<Option<String>>,
    /// Optional outbound alerter. Fired once per transition into a new
    /// degraded reason so the operator gets a push on their phone. None
    /// leaves the struct backwards-compatible with callers (and tests)
    /// that never wire an alerter.
    alerter: Option<Arc<Alerter>>,
}

impl DegradedState {
    pub fn new() -> Self {
        Self {
            reason: RwLock::new(None),
            alerter: None,
        }
    }

    /// Attach an outbound alerter. A transition from healthy → degraded
    /// (or between distinct degraded reasons) fires a single alert whose
    /// `kind` is the reason string. Re-setting the same reason does not
    /// fire again — that's what keeps the retry loop quiet.
    pub fn with_alerter(mut self, alerter: Arc<Alerter>) -> Self {
        self.alerter = Some(alerter);
        self
    }

    /// Record the given reason. Logs ERROR on the transition from healthy
    /// → degraded, or when the reason changes. Re-setting the same reason
    /// is a no-op for logging purposes (so a hot retry loop doesn't spam).
    pub fn set(&self, reason: &str) {
        let mut guard = self.reason.write().expect("DegradedState lock poisoned");
        let changed = !matches!(guard.as_deref(), Some(prev) if prev == reason);
        if changed {
            error!(reason = %reason, "Bridge degraded");
            *guard = Some(reason.to_string());
            if let Some(ref a) = self.alerter {
                a.alert(reason, "Bridge entered degraded state");
            }
        }
    }

    /// Clear the degraded reason. Logs INFO if a reason was set previously.
    pub fn clear(&self) {
        let mut guard = self.reason.write().expect("DegradedState lock poisoned");
        if let Some(prev) = guard.take() {
            info!(was = %prev, "Degraded state cleared");
        }
    }

    /// Returns the current degraded reason, or None if healthy.
    pub fn current(&self) -> Option<String> {
        self.reason
            .read()
            .expect("DegradedState lock poisoned")
            .clone()
    }
}

impl Default for DegradedState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn set_then_current_returns_the_reason() {
        let d = DegradedState::new();
        d.set(CHAT_DB_UNREADABLE);
        assert_eq!(d.current().as_deref(), Some(CHAT_DB_UNREADABLE));
    }

    #[test]
    fn set_then_clear_returns_none() {
        let d = DegradedState::new();
        d.set(WEBHOOK_AUTH_REJECTED);
        d.clear();
        assert_eq!(d.current(), None);
    }

    #[test]
    fn clear_when_healthy_is_noop() {
        let d = DegradedState::new();
        d.clear();
        assert_eq!(d.current(), None);
    }

    #[test]
    fn set_same_reason_twice_does_not_change_state() {
        let d = DegradedState::new();
        d.set(SUPABASE_AUTH_REJECTED);
        d.set(SUPABASE_AUTH_REJECTED);
        assert_eq!(d.current().as_deref(), Some(SUPABASE_AUTH_REJECTED));
    }

    #[test]
    fn set_different_reason_overwrites() {
        let d = DegradedState::new();
        d.set(CHAT_DB_UNREADABLE);
        d.set(SUPABASE_AUTH_REJECTED);
        assert_eq!(d.current().as_deref(), Some(SUPABASE_AUTH_REJECTED));
    }

    #[test]
    fn concurrent_set_and_read_are_deterministic() {
        let d = Arc::new(DegradedState::new());
        let mut handles = Vec::new();
        for i in 0..10 {
            let d2 = d.clone();
            handles.push(std::thread::spawn(move || {
                for _ in 0..100 {
                    if i % 2 == 0 {
                        d2.set(CHAT_DB_UNREADABLE);
                    } else {
                        let _ = d2.current();
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // After the race, the final setter wins — CHAT_DB_UNREADABLE is the
        // only value ever written, so state is deterministic.
        assert_eq!(d.current().as_deref(), Some(CHAT_DB_UNREADABLE));
    }

    #[test]
    fn clear_after_set_transitions_to_healthy() {
        let d = DegradedState::new();
        d.set(WEBHOOK_AUTH_REJECTED);
        assert!(d.current().is_some());
        d.clear();
        assert!(d.current().is_none());
        // Subsequent set works normally
        d.set(CHAT_DB_UNREADABLE);
        assert_eq!(d.current().as_deref(), Some(CHAT_DB_UNREADABLE));
    }

    // -------------------------------------------------------------------
    // Alerter-wiring tests. A mock webhook records HTTP POSTs so we can
    // assert that `set()` fires the alerter exactly once per transition
    // and not on same-reason re-set. `expect(N)` on the mock is enforced
    // on drop — if the count is wrong the test panics at the end.
    // -------------------------------------------------------------------

    use crate::alerter::Alerter;
    use std::time::Duration;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn set_same_reason_twice_fires_alerter_once() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let alerter = Arc::new(Alerter::new(Some(server.uri()), "test".into()));
        let d = DegradedState::new().with_alerter(alerter);
        d.set(CHAT_DB_UNREADABLE);
        d.set(CHAT_DB_UNREADABLE); // transition did not change — no fire.
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    #[tokio::test]
    async fn set_different_reasons_fires_alerter_per_transition() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(2)
            .mount(&server)
            .await;

        let alerter = Arc::new(Alerter::new(Some(server.uri()), "test".into()));
        let d = DegradedState::new().with_alerter(alerter);
        d.set(CHAT_DB_UNREADABLE);
        d.set(SUPABASE_AUTH_REJECTED);
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    #[tokio::test]
    async fn clear_does_not_fire_alerter() {
        let server = MockServer::start().await;
        // exactly one POST — from the initial set; clear must not fire.
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let alerter = Arc::new(Alerter::new(Some(server.uri()), "test".into()));
        let d = DegradedState::new().with_alerter(alerter);
        d.set(CHAT_DB_UNREADABLE);
        d.clear();
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    #[tokio::test]
    async fn new_without_alerter_still_works() {
        // Backwards compatibility: `DegradedState::new()` with no alerter
        // plumbed in must continue to record transitions normally.
        let d = DegradedState::new();
        d.set(WEBHOOK_AUTH_REJECTED);
        assert_eq!(d.current().as_deref(), Some(WEBHOOK_AUTH_REJECTED));
        d.clear();
        assert_eq!(d.current(), None);
    }
}
