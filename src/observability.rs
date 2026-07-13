//! Shared observability handles read by the `/health` endpoint.
//!
//! Each subsystem (watcher, webhook router, outbound worker) records its most
//! recent success into this struct so `/health` can render a consistent
//! snapshot without querying the subsystems directly.

use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Instant;

pub struct ObservedState {
    pub started_at: Instant,
    /// Most recent successful chat.db poll. `None` until the first success.
    pub last_chat_db_poll: RwLock<Option<Instant>>,
    /// Result of the most recent chat.db access attempt.
    /// Initialized to `true` because `main.rs::startup_banner` already
    /// performed a successful read before this struct is constructed.
    pub chat_db_readable: RwLock<bool>,
    /// Most recent successful outbound delivery. `None` until the first send.
    pub last_outbound_send: RwLock<Option<Instant>>,
    /// Per-app map of the most recent webhook-forward result (true = 2xx).
    /// Empty until the first forward attempt.
    pub webhook_per_app: RwLock<HashMap<String, bool>>,
    /// Most recent Supabase query result. `None` means `[supabase]` is
    /// not configured — `/health` surfaces this as `null`.
    pub supabase_reachable: RwLock<Option<bool>>,
}

impl ObservedState {
    pub fn new(supabase_configured: bool) -> Self {
        Self {
            started_at: Instant::now(),
            last_chat_db_poll: RwLock::new(None),
            chat_db_readable: RwLock::new(true),
            last_outbound_send: RwLock::new(None),
            webhook_per_app: RwLock::new(HashMap::new()),
            supabase_reachable: RwLock::new(if supabase_configured { Some(true) } else { None }),
        }
    }

    /// Record the outcome of a chat.db poll attempt. Only successful polls
    /// advance `last_chat_db_poll`; failures still update `chat_db_readable`.
    pub fn record_chat_db_poll(&self, ok: bool) {
        *self.chat_db_readable.write().expect("lock poisoned") = ok;
        if ok {
            *self.last_chat_db_poll.write().expect("lock poisoned") = Some(Instant::now());
        }
    }

    pub fn record_outbound_send(&self) {
        *self.last_outbound_send.write().expect("lock poisoned") = Some(Instant::now());
    }

    pub fn record_webhook(&self, app_name: &str, ok: bool) {
        self.webhook_per_app
            .write()
            .expect("lock poisoned")
            .insert(app_name.to_string(), ok);
    }

    /// Record a Supabase query result. `None` is reserved for
    /// "not configured" — subsystems pass `Some(bool)`.
    pub fn record_supabase(&self, ok: bool) {
        let mut guard = self.supabase_reachable.write().expect("lock poisoned");
        if guard.is_some() {
            *guard = Some(ok);
        }
        // If supabase was never configured (None), leave it None so /health
        // continues to render `null`.
    }

    /// `true` if ANY app's most-recent forward succeeded; `false` if all
    /// known apps most-recently failed; `None` if no forward has happened.
    pub fn webhook_reachable(&self) -> Option<bool> {
        let guard = self.webhook_per_app.read().expect("lock poisoned");
        if guard.is_empty() {
            None
        } else {
            Some(guard.values().any(|ok| *ok))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webhook_reachable_null_when_no_forwards() {
        let obs = ObservedState::new(false);
        assert_eq!(obs.webhook_reachable(), None);
    }

    #[test]
    fn webhook_reachable_true_when_any_app_succeeded() {
        let obs = ObservedState::new(false);
        obs.record_webhook("a", false);
        obs.record_webhook("b", true);
        assert_eq!(obs.webhook_reachable(), Some(true));
    }

    #[test]
    fn webhook_reachable_false_when_all_failed() {
        let obs = ObservedState::new(false);
        obs.record_webhook("a", false);
        obs.record_webhook("b", false);
        assert_eq!(obs.webhook_reachable(), Some(false));
    }

    #[test]
    fn webhook_most_recent_result_wins_per_app() {
        let obs = ObservedState::new(false);
        obs.record_webhook("a", true);
        obs.record_webhook("a", false);
        assert_eq!(obs.webhook_reachable(), Some(false));
    }

    #[test]
    fn supabase_reachable_null_when_unconfigured() {
        let obs = ObservedState::new(false);
        assert_eq!(*obs.supabase_reachable.read().unwrap(), None);
        // record_supabase on unconfigured state is a no-op
        obs.record_supabase(true);
        assert_eq!(*obs.supabase_reachable.read().unwrap(), None);
    }

    #[test]
    fn supabase_reachable_tracks_most_recent_when_configured() {
        let obs = ObservedState::new(true);
        assert_eq!(*obs.supabase_reachable.read().unwrap(), Some(true));
        obs.record_supabase(false);
        assert_eq!(*obs.supabase_reachable.read().unwrap(), Some(false));
        obs.record_supabase(true);
        assert_eq!(*obs.supabase_reachable.read().unwrap(), Some(true));
    }

    #[test]
    fn chat_db_poll_tracks_last_success() {
        let obs = ObservedState::new(false);
        obs.record_chat_db_poll(true);
        assert!(obs.last_chat_db_poll.read().unwrap().is_some());
        assert!(*obs.chat_db_readable.read().unwrap());

        let first = *obs.last_chat_db_poll.read().unwrap();
        obs.record_chat_db_poll(false);
        // Failure does NOT advance last_successful_poll
        assert_eq!(*obs.last_chat_db_poll.read().unwrap(), first);
        assert!(!*obs.chat_db_readable.read().unwrap());
    }
}
