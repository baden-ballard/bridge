//! Outbound error alerts.
//!
//! When something breaks in Bridge (iMessage send fails, webhook forward
//! dead-letters, chat.db becomes unreadable, Supabase auth is rejected,
//! etc.) the operator wants to know *now*, on their phone. This module
//! POSTs a small JSON body to a user-configured webhook (Discord / Slack
//! / ntfy / Pushover / custom relay) each time a new error fires.
//!
//! ## Design
//!
//! - **Opt-in.** When `webhook_url` is `None`, `alert()` is a silent no-op.
//!   This is the default — Bridge must start and run normally with alerts
//!   disabled, and must emit no additional startup noise.
//! - **Fire-and-forget with retry.** `alert()` never blocks and never
//!   propagates errors into the caller. The spawned task retries transport
//!   errors and 5xx responses (defaults: 3 attempts with 1s + 3s backoffs);
//!   4xx responses are not retried (a config/auth error won't get fixed
//!   by hammering). Persistent failures are logged at `warn!` and dropped.
//! - **Per-kind debounce.** A repeated `kind` within
//!   [`DEBOUNCE_WINDOW`] is suppressed so a hot retry loop cannot spam
//!   the webhook. Different `kind`s are independent.
//! - **Process-wide global.** A `OnceLock<Arc<Alerter>>` is installed by
//!   `main` so sync fire sites (the blocking `sender::send_message` and
//!   the sync `webhook::write_inbound_deadletter`) can reach the alerter
//!   without threading an `Arc<Alerter>` parameter through five call
//!   sites. `DegradedState` still holds its own `Arc<Alerter>` since
//!   that wiring is local and the task spec prefers it.

use reqwest::Client;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;
use tracing::warn;

/// Window during which a repeated alert with the same `kind` is dropped.
/// Five minutes is long enough to cover a hot retry loop but short enough
/// that a recurring fault still re-surfaces.
pub const DEBOUNCE_WINDOW: Duration = Duration::from_secs(300);

/// HTTP timeout for a single alert POST attempt. Alerting is best-effort —
/// a slow webhook must never stall the caller.
const ALERT_HTTP_TIMEOUT: Duration = Duration::from_secs(5);

/// Sleeps between retry attempts. A flaky webhook (transient 5xx, network
/// blip) shouldn't silently swallow alerts. 4xx and 401/403 are not retried
/// since they're user/config errors.
const ALERT_RETRY_BACKOFFS: &[Duration] =
    &[Duration::from_secs(1), Duration::from_secs(3)];

/// Fire-and-forget error alerter. Cheap to clone via `Arc`.
pub struct Alerter {
    /// Destination webhook. `None` ⇒ `alert()` is a total no-op.
    webhook_url: Option<String>,
    /// Short label identifying the host (e.g. `office-mini`). Rendered
    /// into every payload so multi-Mac operators can see *which* Mac
    /// raised the alert.
    node_name: String,
    client: Client,
    /// Runtime handle captured at construction. Using the handle (instead
    /// of `tokio::spawn`) means `alert()` works from any context —
    /// including sync fns running inside `spawn_blocking`.
    handle: Handle,
    /// `kind` → last fire time. Behind a `Mutex` because `alert()` is
    /// called from both async tasks and sync blocking code.
    debounce: Mutex<HashMap<String, Instant>>,
    debounce_window: Duration,
}

impl Alerter {
    /// Construct a new alerter. Must be called from within a tokio
    /// runtime — the current runtime handle is captured for later spawns.
    ///
    /// `webhook_url` is filtered: an empty string is treated as unset.
    pub fn new(webhook_url: Option<String>, node_name: String) -> Self {
        let client = Client::builder()
            .timeout(ALERT_HTTP_TIMEOUT)
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            webhook_url: webhook_url.filter(|s| !s.is_empty()),
            node_name,
            client,
            handle: Handle::current(),
            debounce: Mutex::new(HashMap::new()),
            debounce_window: DEBOUNCE_WINDOW,
        }
    }

    /// Test-only override for the debounce window so tests do not have to
    /// wait five real minutes to exercise expiry.
    #[cfg(test)]
    fn with_debounce_window(mut self, window: Duration) -> Self {
        self.debounce_window = window;
        self
    }

    /// Fire an alert. Returns immediately.
    ///
    /// Contract:
    /// - When no webhook URL is configured: returns without touching the
    ///   debounce map or spawning anything.
    /// - When the same `kind` fired within the debounce window: dropped.
    /// - Otherwise: spawns one HTTP POST. Transport errors and non-2xx
    ///   responses are logged at `warn!` and discarded.
    pub fn alert(&self, kind: &str, detail: &str) {
        let Some(url) = self.webhook_url.clone() else {
            return;
        };

        let now = Instant::now();
        {
            let mut guard = self
                .debounce
                .lock()
                .expect("alerter debounce lock poisoned");
            if let Some(last) = guard.get(kind) {
                if now.duration_since(*last) < self.debounce_window {
                    return;
                }
            }
            guard.insert(kind.to_string(), now);
        }

        let client = self.client.clone();
        let node = self.node_name.clone();
        let kind_owned = kind.to_string();
        let detail_owned = detail.to_string();
        let ts = chrono::Utc::now().to_rfc3339();
        let content = format!("[Bridge:{}] {}: {}", node, kind_owned, detail_owned);
        let payload = serde_json::json!({
            "content": content,
            "node": node,
            "kind": kind_owned,
            "detail": detail_owned,
            "ts": ts,
        });

        let kind_for_log = kind_owned;
        let backoffs = ALERT_RETRY_BACKOFFS;
        self.handle.spawn(async move {
            // Total attempts = 1 + len(backoffs). After the last attempt
            // fails we log warn! and drop the alert.
            let max_attempts = 1 + backoffs.len();
            for attempt in 0..max_attempts {
                match client.post(&url).json(&payload).send().await {
                    Ok(resp) => {
                        let status = resp.status();
                        if status.is_success() {
                            return;
                        }
                        // 4xx is a config/auth issue — retrying won't help.
                        if status.is_client_error() {
                            warn!(
                                status = %status,
                                kind = %kind_for_log,
                                "Alert webhook rejected with 4xx — not retrying"
                            );
                            return;
                        }
                        // 5xx and other non-success: log on the final attempt only.
                        if attempt + 1 == max_attempts {
                            warn!(
                                status = %status,
                                kind = %kind_for_log,
                                attempts = max_attempts,
                                "Alert webhook returned non-success after retries"
                            );
                            return;
                        }
                    }
                    Err(e) => {
                        if attempt + 1 == max_attempts {
                            warn!(
                                error = %e,
                                kind = %kind_for_log,
                                attempts = max_attempts,
                                "Alert webhook POST failed after retries"
                            );
                            return;
                        }
                    }
                }
                if attempt < backoffs.len() {
                    tokio::time::sleep(backoffs[attempt]).await;
                }
            }
        });
    }
}

// ---------------------------------------------------------------------------
// Process-wide shared alerter.
//
// Sync fire sites (`sender::send_message`, `webhook::write_inbound_deadletter`)
// reach the alerter through this global. See module docs for rationale.
// ---------------------------------------------------------------------------

static GLOBAL: OnceLock<Arc<Alerter>> = OnceLock::new();

/// Install the process-wide alerter. Only the first call wins; later
/// calls are ignored (matches `OnceLock::set` semantics). Safe to call
/// even when alerts are disabled — the installed alerter simply has a
/// `None` webhook URL and all `alert()` calls become no-ops.
pub fn install_global(alerter: Arc<Alerter>) {
    let _ = GLOBAL.set(alerter);
}

/// Read the installed process-wide alerter, if any. Returns `None` when
/// `install_global` has not yet been called (e.g. from a unit test that
/// never wires one up).
pub fn global() -> Option<Arc<Alerter>> {
    GLOBAL.get().cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path as wm_path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn alert_with_no_url_is_noop() {
        let alerter = Alerter::new(None, "test-node".into());
        // Must not panic and must not touch the debounce map in a way
        // that would later surprise us; any subsequent alert must also be
        // a no-op.
        alerter.alert("send_failure", "ignored");
        alerter.alert("send_failure", "ignored again");
        assert!(
            alerter
                .debounce
                .lock()
                .unwrap()
                .is_empty(),
            "no-op alerter must not touch debounce state"
        );
    }

    #[tokio::test]
    async fn empty_url_is_treated_as_unset() {
        let alerter = Alerter::new(Some(String::new()), "test-node".into());
        alerter.alert("send_failure", "ignored");
        assert!(alerter.webhook_url.is_none());
    }

    #[tokio::test]
    async fn debounce_collapses_same_kind_within_window() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/webhook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let alerter = Alerter::new(
            Some(format!("{}/webhook", server.uri())),
            "test-node".into(),
        );
        alerter.alert("send_failure", "first");
        alerter.alert("send_failure", "second");
        alerter.alert("send_failure", "third");

        // Give the one spawned task time to hit the mock before drop.
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    #[tokio::test]
    async fn different_kinds_emit_independently() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/webhook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(3)
            .mount(&server)
            .await;

        let alerter = Alerter::new(
            Some(format!("{}/webhook", server.uri())),
            "test-node".into(),
        );
        alerter.alert("send_failure", "a");
        alerter.alert("webhook_dead_letter", "b");
        alerter.alert("chat_db_unreadable", "c");

        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    #[tokio::test]
    async fn payload_shape_includes_node_kind_and_ts() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/webhook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let alerter = Alerter::new(
            Some(format!("{}/webhook", server.uri())),
            "office-mini".into(),
        );
        alerter.alert(
            "send_failure",
            "iMessage+SMS failed to ***4567: osascript exit 1",
        );
        tokio::time::sleep(Duration::from_millis(200)).await;

        let reqs = server
            .received_requests()
            .await
            .expect("requests recorded");
        assert_eq!(reqs.len(), 1);
        let body: serde_json::Value =
            serde_json::from_slice(&reqs[0].body).expect("valid JSON body");
        assert_eq!(body["node"], "office-mini");
        assert_eq!(body["kind"], "send_failure");
        assert_eq!(
            body["detail"],
            "iMessage+SMS failed to ***4567: osascript exit 1"
        );
        assert!(
            body["content"]
                .as_str()
                .unwrap()
                .starts_with("[Bridge:office-mini] send_failure:"),
            "content must prefix with [Bridge:<node>] <kind>:"
        );
        // RFC3339 sanity: contains 'T' and ends with 'Z' or has a timezone
        // offset. Good enough without pulling in a parser.
        let ts = body["ts"].as_str().unwrap();
        assert!(
            ts.contains('T') && (ts.ends_with('Z') || ts.contains('+') || ts.contains('-')),
            "ts must be RFC3339, got {}",
            ts
        );
    }

    #[tokio::test]
    async fn http_failure_is_swallowed() {
        // Port 1 is reliably unreachable on every platform we target.
        let alerter = Alerter::new(
            Some("http://127.0.0.1:1/alert".to_string()),
            "test".into(),
        );
        alerter.alert("send_failure", "will-fail");
        // Give the spawned task time to connect-error out.
        tokio::time::sleep(Duration::from_millis(200)).await;
        // Reaching here without panic proves the contract.
    }

    #[tokio::test]
    async fn debounce_expiry_allows_new_alert() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/webhook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(2)
            .mount(&server)
            .await;

        let alerter = Alerter::new(
            Some(format!("{}/webhook", server.uri())),
            "test".into(),
        )
        .with_debounce_window(Duration::from_millis(50));
        alerter.alert("send_failure", "one");
        tokio::time::sleep(Duration::from_millis(80)).await;
        alerter.alert("send_failure", "two");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
