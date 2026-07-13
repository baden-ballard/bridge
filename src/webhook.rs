use crate::config::AppConfig;
use crate::degraded::{DegradedState, WEBHOOK_AUTH_REJECTED};
use crate::observability::ObservedState;
use crate::watcher::{AttachmentInfo, Effect, InboundEvent, InboundMessage, ReplyTo};
use hmac::{Hmac, Mac};
use reqwest::Client;
use serde::Serialize;
use sha2::Sha256;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info, warn};

type HmacSha256 = Hmac<Sha256>;

/// HMAC-SHA256 signature over `body`, hex-encoded lowercase. Format matches
/// GitHub's `X-Hub-Signature-256` convention.
/// Compatible with: openssl dgst -sha256 -hmac "$SECRET"
pub(crate) fn hmac_sha256_hex(body: &[u8], secret: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret)
        .expect("HMAC-SHA256 accepts a key of any length");
    mac.update(body);
    let bytes = mac.finalize().into_bytes();
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{:02x}", b);
    }
    out
}

/// Backoff (seconds) between webhook-forward retries. Matches the M4 spec.
pub const WEBHOOK_BACKOFF_SECS: [u64; 3] = [1, 3, 10];

pub const WEBHOOK_MAX_ATTEMPTS: usize = 3;

/// Returns the wait duration before the next retry given how many attempts
/// have already been made (1-based). Attempt 1 has no preceding wait.
pub fn webhook_backoff(next_attempt: usize) -> Duration {
    let idx = next_attempt.saturating_sub(2);
    let idx = idx.min(WEBHOOK_BACKOFF_SECS.len() - 1);
    Duration::from_secs(WEBHOOK_BACKOFF_SECS[idx])
}

// ---------------------------------------------------------------------------
// Per-variant payload types. Each field name is exactly what receivers see.
// ---------------------------------------------------------------------------

/// Wire-level `reply_to` block on a `message_inbound` payload. Omitted from
/// the outer payload (via `#[serde(skip_serializing_if = "Option::is_none")]`
/// on the parent) so plain messages stay byte-compatible with receivers
/// that don't know about reply threading.
#[derive(Debug, Serialize, Clone)]
struct ReplyToWire {
    message_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    thread_originator_part: Option<String>,
}

impl From<&ReplyTo> for ReplyToWire {
    fn from(r: &ReplyTo) -> Self {
        Self {
            message_id: r.message_id.clone(),
            thread_originator_part: r.thread_originator_part.clone(),
        }
    }
}

/// Wire-level `effect` block.
#[derive(Debug, Serialize, Clone)]
struct EffectWire {
    kind: String,
    id: String,
    /// `None` serializes as JSON `null` — this is the spec: unknown labels
    /// propagate the raw `id` with `"label": null`, not an absent key.
    label: Option<String>,
}

impl From<&Effect> for EffectWire {
    fn from(e: &Effect) -> Self {
        Self {
            kind: e.kind.clone(),
            id: e.id.clone(),
            label: e.label.clone(),
        }
    }
}

/// Message (`event: "message_inbound"`). `reply_to` and `effect` are absent
/// when None so the payload stays byte-compatible with receivers that
/// predate those two fields.
#[derive(Debug, Serialize)]
struct MessagePayload {
    event: &'static str,
    contact: String,
    text: String,
    message_type: String,
    message_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    reply_to: Option<ReplyToWire>,
    #[serde(skip_serializing_if = "Option::is_none")]
    effect: Option<EffectWire>,
}

#[derive(Debug, Serialize)]
struct TapbackPayload<'a> {
    event: &'static str,
    contact: &'a str,
    reaction: &'a str,
    action: &'a str,
    target_message_id: &'a str,
}

/// Wire-level attachment. The JSON field is `type`, not `mime_type`, per the
/// spec under Task D #2.
#[derive(Debug, Serialize)]
struct AttachmentWire<'a> {
    #[serde(rename = "type")]
    mime_type: &'a str,
    path: &'a str,
    filename: &'a str,
}

impl<'a> From<&'a AttachmentInfo> for AttachmentWire<'a> {
    fn from(a: &'a AttachmentInfo) -> Self {
        Self {
            mime_type: &a.mime_type,
            path: &a.path,
            filename: &a.filename,
        }
    }
}

#[derive(Debug, Serialize)]
struct AttachmentPayload<'a> {
    event: &'static str,
    contact: &'a str,
    text: &'a str,
    attachments: Vec<AttachmentWire<'a>>,
}

#[derive(Debug, Serialize)]
struct ReadReceiptPayload<'a> {
    event: &'static str,
    contact: &'a str,
    target_message_id: &'a str,
}

#[derive(Debug, Serialize)]
struct EditedPayload<'a> {
    event: &'static str,
    contact: &'a str,
    target_message_id: &'a str,
    new_text: &'a str,
}

#[derive(Debug, Serialize)]
struct UnsentPayload<'a> {
    event: &'static str,
    contact: &'a str,
    target_message_id: &'a str,
}

fn build_message_payload(m: &InboundMessage) -> MessagePayload {
    MessagePayload {
        event: "message_inbound",
        contact: m.phone.clone(),
        text: m.text.clone(),
        message_type: if m.is_imessage {
            "imessage".to_string()
        } else {
            "sms".to_string()
        },
        // Synthetic ID format. Existing receivers index on this — real GUID
        // correlation happens through the `target_message_id` field on the
        // event variants that need it (tapbacks, edits, unsends).
        message_id: format!("bridge-{}-{}", m.rowid, m.timestamp_unix),
        reply_to: m.reply_to.as_ref().map(ReplyToWire::from),
        effect: m.effect.as_ref().map(EffectWire::from),
    }
}

fn serialize_event(event: &InboundEvent) -> serde_json::Result<Vec<u8>> {
    match event {
        InboundEvent::Message(m) => serde_json::to_vec(&build_message_payload(m)),
        InboundEvent::Tapback(t) => serde_json::to_vec(&TapbackPayload {
            event: "tapback_inbound",
            contact: &t.phone,
            reaction: &t.reaction,
            action: &t.action,
            target_message_id: &t.target_message_id,
        }),
        InboundEvent::Attachment(a) => serde_json::to_vec(&AttachmentPayload {
            event: "attachment_inbound",
            contact: &a.phone,
            text: &a.text,
            attachments: a.attachments.iter().map(AttachmentWire::from).collect(),
        }),
        InboundEvent::ReadReceipt(r) => serde_json::to_vec(&ReadReceiptPayload {
            event: "read_receipt",
            contact: &r.phone,
            target_message_id: &r.target_message_id,
        }),
        InboundEvent::Edited(e) => serde_json::to_vec(&EditedPayload {
            event: "message_edited",
            contact: &e.phone,
            target_message_id: &e.target_message_id,
            new_text: &e.new_text,
        }),
        InboundEvent::Unsent(u) => serde_json::to_vec(&UnsentPayload {
            event: "message_unsent",
            contact: &u.phone,
            target_message_id: &u.target_message_id,
        }),
    }
}

pub struct WebhookRouter {
    client: Client,
    apps: Vec<AppConfig>,
    /// Where to write the structured dead-letter log when forwarding fails
    /// permanently after all retries.
    deadletter_path: PathBuf,
    /// Shared secret used to HMAC-sign outbound forwards. When `None`, no
    /// `X-Bridge-Signature` header is emitted (fail-open, backwards-compatible).
    signing_secret: Option<String>,
    degraded: Option<Arc<DegradedState>>,
    observed: Option<Arc<ObservedState>>,
}

impl WebhookRouter {
    pub fn new(apps: Vec<AppConfig>) -> Self {
        Self::with_deadletter_path(apps, default_deadletter_path())
    }

    pub fn with_deadletter_path(apps: Vec<AppConfig>, deadletter_path: PathBuf) -> Self {
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::limited(5))
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            client,
            apps,
            deadletter_path,
            signing_secret: None,
            degraded: None,
            observed: None,
        }
    }

    /// Builder-style setter for the HMAC-signing secret. Pass `None` to leave
    /// signing disabled.
    pub fn with_signing_secret(mut self, secret: Option<String>) -> Self {
        self.signing_secret = secret.filter(|s| !s.is_empty());
        self
    }

    pub fn with_observability(
        mut self,
        degraded: Arc<DegradedState>,
        observed: Arc<ObservedState>,
    ) -> Self {
        self.degraded = Some(degraded);
        self.observed = Some(observed);
        self
    }

    /// Forward an inbound event to all matching apps. Per-app retries run
    /// sequentially so that one slow app does not block another; sequential
    /// apps keep the main loop simple and avoid amplifying load.
    pub async fn forward(&self, event: &InboundEvent) {
        let phone = event.phone().to_string();
        for app in &self.apps {
            if let Some(ref phones) = app.phones {
                if !phones.iter().any(|p| p == &phone) {
                    continue;
                }
            }

            match self.forward_to_app(app, event).await {
                Ok(()) => {
                    if let Some(ref obs) = self.observed {
                        obs.record_webhook(&app.name, true);
                    }
                    if let Some(ref d) = self.degraded {
                        if d.current().as_deref() == Some(WEBHOOK_AUTH_REJECTED) {
                            d.clear();
                        }
                    }
                }
                Err(e) => {
                    if let Some(ref obs) = self.observed {
                        obs.record_webhook(&app.name, false);
                    }
                    if e.auth_rejected {
                        if let Some(ref d) = self.degraded {
                            d.set(WEBHOOK_AUTH_REJECTED);
                        }
                    }
                    error!(
                        app = %app.name,
                        rowid = event.rowid(),
                        error = %e.message,
                        auth_rejected = e.auth_rejected,
                        "Permanent webhook failure; writing to inbound dead-letter"
                    );
                    write_inbound_deadletter(&self.deadletter_path, app, event, &e.message);
                }
            }
        }
    }

    async fn forward_to_app(
        &self,
        app: &AppConfig,
        event: &InboundEvent,
    ) -> Result<(), ForwardError> {
        // Serialize once; sign the exact bytes that hit the wire.
        let body_bytes = serialize_event(event).map_err(|e| ForwardError {
            message: format!("failed to serialize webhook payload: {}", e),
            auth_rejected: false,
        })?;
        let signature_header = self
            .signing_secret
            .as_ref()
            .map(|secret| format!("sha256={}", hmac_sha256_hex(&body_bytes, secret.as_bytes())));

        let mut last_err: Option<String> = None;

        for attempt in 1..=WEBHOOK_MAX_ATTEMPTS {
            if attempt > 1 {
                let wait = webhook_backoff(attempt);
                warn!(
                    app = %app.name,
                    attempt,
                    wait_secs = wait.as_secs(),
                    "Retrying webhook after backoff"
                );
                tokio::time::sleep(wait).await;
            }

            let mut req = self
                .client
                .post(&app.webhook_url)
                .header("Content-Type", "application/json");

            if let Some(ref auth) = app.auth_header {
                let auth_val = if auth.starts_with("Basic ") || auth.starts_with("Bearer ") {
                    auth.clone()
                } else {
                    format!("Basic {}", auth)
                };
                req = req.header("Authorization", auth_val);
            }

            if let Some(ref bypass) = app.bypass_header {
                req = req.header("x-vercel-protection-bypass", bypass.as_str());
            }

            if let Some(ref sig) = signature_header {
                req = req.header("X-Bridge-Signature", sig.as_str());
            }

            match req.body(body_bytes.clone()).send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        info!(
                            app = %app.name,
                            rowid = event.rowid(),
                            phone = %event.phone(),
                            kind = event_kind(event),
                            attempt,
                            "Forwarded to {} ({})",
                            app.name,
                            status
                        );
                        return Ok(());
                    } else if status.is_server_error() {
                        let body = resp.text().await.unwrap_or_default();
                        warn!(
                            app = %app.name,
                            status = %status,
                            attempt,
                            "Server error, will retry"
                        );
                        last_err = Some(format!("HTTP {} {}", status, body));
                    } else {
                        let code = status.as_u16();
                        let body = resp.text().await.unwrap_or_default();
                        let auth_rejected = code == 401 || code == 403;
                        return Err(ForwardError {
                            message: format!("{}: {} {}", app.name, status, body),
                            auth_rejected,
                        });
                    }
                }
                Err(e) => {
                    warn!(
                        app = %app.name,
                        attempt,
                        error = %e,
                        "Network error, will retry"
                    );
                    last_err = Some(e.to_string());
                }
            }
        }

        Err(ForwardError {
            message: format!(
                "{}: failed after {} attempts: {}",
                app.name,
                WEBHOOK_MAX_ATTEMPTS,
                last_err.unwrap_or_default()
            ),
            auth_rejected: false,
        })
    }
}

fn event_kind(event: &InboundEvent) -> &'static str {
    match event {
        InboundEvent::Message(_) => "message",
        InboundEvent::Tapback(_) => "tapback",
        InboundEvent::Attachment(_) => "attachment",
        InboundEvent::ReadReceipt(_) => "read_receipt",
        InboundEvent::Edited(_) => "edited",
        InboundEvent::Unsent(_) => "unsent",
    }
}

#[derive(Debug)]
struct ForwardError {
    message: String,
    auth_rejected: bool,
}

#[derive(Debug, Serialize)]
struct DeadletterEntry<'a> {
    timestamp: String,
    app: &'a str,
    webhook_url: &'a str,
    /// Event kind name (e.g. "message", "tapback") for at-a-glance filtering.
    kind: &'a str,
    contact: &'a str,
    rowid: i64,
    /// Full JSON payload as it would have been sent. Kept as a raw Value so
    /// operators can replay without guessing the shape.
    payload: serde_json::Value,
    error: &'a str,
}

fn write_inbound_deadletter(path: &Path, app: &AppConfig, event: &InboundEvent, error: &str) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }

    let payload_bytes = match serialize_event(event) {
        Ok(b) => b,
        Err(e) => {
            error!(error = %e, "Failed to re-serialize event for dead-letter");
            return;
        }
    };
    let payload_value: serde_json::Value = match serde_json::from_slice(&payload_bytes) {
        Ok(v) => v,
        Err(e) => {
            error!(error = %e, "Failed to re-parse event bytes as Value");
            return;
        }
    };

    let entry = DeadletterEntry {
        timestamp: chrono::Utc::now().to_rfc3339(),
        app: &app.name,
        webhook_url: &app.webhook_url,
        kind: event_kind(event),
        contact: event.phone(),
        rowid: event.rowid(),
        payload: payload_value,
        error,
    };
    let line = match serde_json::to_string(&entry) {
        Ok(s) => s,
        Err(e) => {
            error!(error = %e, "Failed to serialize dead-letter entry");
            return;
        }
    };
    match std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        Ok(mut f) => {
            if let Err(e) = writeln!(f, "{}", line) {
                error!(path = %path.display(), error = %e, "Failed to write dead-letter line");
            }
        }
        Err(e) => {
            error!(path = %path.display(), error = %e, "Failed to open dead-letter file");
        }
    }

    if let Some(alerter) = crate::alerter::global() {
        let detail = format!(
            "app '{}' dead-lettered after retries ({}): {}",
            app.name,
            event_kind(event),
            clip_for_alert(error, 200)
        );
        alerter.alert("webhook_dead_letter", &detail);
    }
}

/// Char-boundary-safe clip used when feeding raw error strings into an
/// alert `detail` field.
fn clip_for_alert(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    let end = trimmed
        .char_indices()
        .nth(max_chars)
        .map(|(i, _)| i)
        .unwrap_or(trimmed.len());
    format!("{}…", &trimmed[..end])
}

fn default_deadletter_path() -> PathBuf {
    let home = dirs::home_dir().unwrap_or_default();
    home.join(".bridge/inbound-deadletter.log")
}

// ---------------------------------------------------------------------------
// Helper constructors (retained as `pub(crate)` so callers elsewhere in the
// binary can still build Message events cleanly).
// ---------------------------------------------------------------------------

impl InboundMessage {
    /// Convenience for tests and for callers that only have a plain message
    /// (no reply, no effect).
    #[cfg(test)]
    pub(crate) fn plain(
        rowid: i64,
        phone: &str,
        text: &str,
        timestamp_unix: i64,
        is_imessage: bool,
    ) -> Self {
        Self {
            rowid,
            phone: phone.to_string(),
            text: text.to_string(),
            timestamp_unix,
            is_imessage,
            reply_to: None,
            effect: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::watcher::{
        AttachmentInfo, Effect, InboundAttachment, InboundEdited, InboundReadReceipt,
        InboundTapback, InboundUnsent, ReplyTo,
    };
    use tempfile::tempdir;
    use wiremock::matchers::{method, path as wm_path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn plain_msg(text: &str) -> InboundEvent {
        InboundEvent::Message(InboundMessage::plain(
            42,
            "+15551234567",
            text,
            1_700_000_000,
            true,
        ))
    }

    fn tapback_event() -> InboundEvent {
        InboundEvent::Tapback(InboundTapback {
            rowid: 43,
            phone: "+15551234567".into(),
            reaction: "loved".into(),
            action: "added".into(),
            target_message_id: "ORIG-GUID".into(),
        })
    }

    fn attachment_event() -> InboundEvent {
        InboundEvent::Attachment(InboundAttachment {
            rowid: 44,
            phone: "+15551234567".into(),
            text: "check it".into(),
            attachments: vec![AttachmentInfo {
                mime_type: "image/jpeg".into(),
                path: "/tmp/IMG_1234.jpg".into(),
                filename: "IMG_1234.jpg".into(),
            }],
        })
    }

    fn read_receipt_event() -> InboundEvent {
        InboundEvent::ReadReceipt(InboundReadReceipt {
            rowid: 45,
            phone: "+15551234567".into(),
            target_message_id: "OUT-GUID".into(),
        })
    }

    fn edited_event() -> InboundEvent {
        InboundEvent::Edited(InboundEdited {
            rowid: 46,
            phone: "+15551234567".into(),
            target_message_id: "EDIT-GUID".into(),
            new_text: "edited text".into(),
        })
    }

    fn unsent_event() -> InboundEvent {
        InboundEvent::Unsent(InboundUnsent {
            rowid: 47,
            phone: "+15551234567".into(),
            target_message_id: "UNSENT-GUID".into(),
        })
    }

    #[test]
    fn plain_message_omits_reply_to_and_effect() {
        let bytes = serialize_event(&plain_msg("hello")).unwrap();
        let s = std::str::from_utf8(&bytes).unwrap();
        assert!(!s.contains("reply_to"), "reply_to must be absent: {}", s);
        assert!(!s.contains("effect"), "effect must be absent: {}", s);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["event"], "message_inbound");
        assert_eq!(v["contact"], "+15551234567");
        assert_eq!(v["text"], "hello");
        assert_eq!(v["message_type"], "imessage");
        assert!(v["message_id"].as_str().unwrap().starts_with("bridge-42-"));
    }

    #[test]
    fn reply_message_includes_reply_to_block() {
        let event = InboundEvent::Message(InboundMessage {
            rowid: 100,
            phone: "+15551234567".into(),
            text: "yeah agreed".into(),
            timestamp_unix: 1,
            is_imessage: true,
            reply_to: Some(ReplyTo {
                message_id: "ORIG".into(),
                thread_originator_part: Some("0:0:0".into()),
            }),
            effect: None,
        });
        let bytes = serialize_event(&event).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["reply_to"]["message_id"], "ORIG");
        assert_eq!(v["reply_to"]["thread_originator_part"], "0:0:0");
        assert!(v.get("effect").is_none());
    }

    #[test]
    fn effect_message_serializes_with_label_null_for_unknown_id() {
        let event = InboundEvent::Message(InboundMessage {
            rowid: 101,
            phone: "+15551234567".into(),
            text: "surprise".into(),
            timestamp_unix: 1,
            is_imessage: true,
            reply_to: None,
            effect: Some(Effect {
                kind: "expressive".into(),
                id: "com.apple.messages.effect.CKBogusEffect".into(),
                label: None,
            }),
        });
        let bytes = serialize_event(&event).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["effect"]["kind"], "expressive");
        assert_eq!(v["effect"]["id"], "com.apple.messages.effect.CKBogusEffect");
        assert!(v["effect"]["label"].is_null(), "label must serialize as null");
    }

    #[test]
    fn tapback_payload_shape() {
        let bytes = serialize_event(&tapback_event()).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["event"], "tapback_inbound");
        assert_eq!(v["contact"], "+15551234567");
        assert_eq!(v["reaction"], "loved");
        assert_eq!(v["action"], "added");
        assert_eq!(v["target_message_id"], "ORIG-GUID");
    }

    #[test]
    fn attachment_payload_uses_type_not_mime_type() {
        let bytes = serialize_event(&attachment_event()).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["event"], "attachment_inbound");
        assert_eq!(v["text"], "check it");
        assert_eq!(v["attachments"][0]["type"], "image/jpeg");
        assert_eq!(v["attachments"][0]["path"], "/tmp/IMG_1234.jpg");
        assert_eq!(v["attachments"][0]["filename"], "IMG_1234.jpg");
        // Verify we didn't leak the internal field name.
        assert!(v["attachments"][0].get("mime_type").is_none());
    }

    #[test]
    fn read_receipt_payload_shape() {
        let bytes = serialize_event(&read_receipt_event()).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["event"], "read_receipt");
        assert_eq!(v["contact"], "+15551234567");
        assert_eq!(v["target_message_id"], "OUT-GUID");
    }

    #[test]
    fn edited_payload_shape() {
        let bytes = serialize_event(&edited_event()).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["event"], "message_edited");
        assert_eq!(v["new_text"], "edited text");
        assert_eq!(v["target_message_id"], "EDIT-GUID");
    }

    #[test]
    fn unsent_payload_shape() {
        let bytes = serialize_event(&unsent_event()).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["event"], "message_unsent");
        assert_eq!(v["target_message_id"], "UNSENT-GUID");
    }

    #[test]
    fn webhook_backoff_progression() {
        assert_eq!(webhook_backoff(2), Duration::from_secs(1));
        assert_eq!(webhook_backoff(3), Duration::from_secs(3));
        assert_eq!(webhook_backoff(4), Duration::from_secs(10));
    }

    #[tokio::test]
    async fn succeeds_on_first_try_no_deadletter() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let deadletter = dir.path().join("inbound-deadletter.log");
        let app = AppConfig {
            name: "test".into(),
            webhook_url: format!("{}/hook", server.uri()),
            auth_header: None,
            bypass_header: None,
            phones: None,
        };
        let router = WebhookRouter::with_deadletter_path(vec![app], deadletter.clone());
        router.forward(&plain_msg("hello")).await;
        assert!(!deadletter.exists(), "no dead-letter expected on success");
    }

    #[tokio::test]
    async fn retries_on_5xx_then_succeeds() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/hook"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(wm_path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let deadletter = dir.path().join("inbound-deadletter.log");
        let app = AppConfig {
            name: "flaky".into(),
            webhook_url: format!("{}/hook", server.uri()),
            auth_header: None,
            bypass_header: None,
            phones: None,
        };
        let router = WebhookRouter::with_deadletter_path(vec![app], deadletter.clone());
        router.forward(&plain_msg("retryable")).await;
        assert!(!deadletter.exists());
    }

    #[tokio::test]
    async fn dead_letters_after_three_5xx() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/hook"))
            .respond_with(ResponseTemplate::new(500))
            .expect(3)
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let deadletter = dir.path().join("inbound-deadletter.log");
        let app = AppConfig {
            name: "always500".into(),
            webhook_url: format!("{}/hook", server.uri()),
            auth_header: None,
            bypass_header: None,
            phones: None,
        };
        let router = WebhookRouter::with_deadletter_path(vec![app], deadletter.clone());
        router.forward(&plain_msg("doomed")).await;
        assert!(deadletter.exists(), "dead-letter file must be written");
        let contents = std::fs::read_to_string(&deadletter).unwrap();
        let line = contents.lines().next().expect("one line per failure");
        let parsed: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(parsed["app"], "always500");
        assert_eq!(parsed["contact"], "+15551234567");
        assert_eq!(parsed["kind"], "message");
        assert_eq!(parsed["payload"]["text"], "doomed");
        assert!(parsed["error"].as_str().unwrap().contains("500"));
    }

    #[tokio::test]
    async fn does_not_retry_on_4xx() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/hook"))
            .respond_with(ResponseTemplate::new(401))
            .expect(1)
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let deadletter = dir.path().join("inbound-deadletter.log");
        let app = AppConfig {
            name: "unauth".into(),
            webhook_url: format!("{}/hook", server.uri()),
            auth_header: None,
            bypass_header: None,
            phones: None,
        };
        let router = WebhookRouter::with_deadletter_path(vec![app], deadletter.clone());
        router.forward(&plain_msg("bad-auth")).await;
        assert!(deadletter.exists(), "permanent failure writes dead-letter");
    }

    #[tokio::test]
    async fn signs_when_secret_configured() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let secret = "shared-secret-value";
        let dir = tempdir().unwrap();
        let deadletter = dir.path().join("inbound-deadletter.log");
        let app = AppConfig {
            name: "signed".into(),
            webhook_url: format!("{}/hook", server.uri()),
            auth_header: None,
            bypass_header: None,
            phones: None,
        };
        let router = WebhookRouter::with_deadletter_path(vec![app], deadletter)
            .with_signing_secret(Some(secret.to_string()));
        router.forward(&plain_msg("signed-body")).await;

        let received = server.received_requests().await.expect("requests recorded");
        assert_eq!(received.len(), 1);
        let req = &received[0];
        let sig = req
            .headers
            .get("x-bridge-signature")
            .expect("X-Bridge-Signature header present when secret configured")
            .to_str()
            .unwrap();
        assert!(sig.starts_with("sha256="), "header must be sha256=<hex>, got {}", sig);
        let expected = format!("sha256={}", hmac_sha256_hex(&req.body, secret.as_bytes()));
        assert_eq!(sig, expected);
    }

    #[tokio::test]
    async fn no_signature_when_secret_absent() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let deadletter = dir.path().join("inbound-deadletter.log");
        let app = AppConfig {
            name: "unsigned".into(),
            webhook_url: format!("{}/hook", server.uri()),
            auth_header: None,
            bypass_header: None,
            phones: None,
        };
        let router = WebhookRouter::with_deadletter_path(vec![app], deadletter);
        router.forward(&plain_msg("plain")).await;

        let received = server.received_requests().await.expect("requests recorded");
        assert_eq!(received.len(), 1);
        assert!(
            received[0].headers.get("x-bridge-signature").is_none(),
            "no signature header should be sent when secret is unset"
        );
    }

    #[test]
    fn empty_body_still_signed() {
        let secret = b"secret";
        let expected = "f9e66e179b6747ae54108f82f8ade8b3c25d76fd30afde6c395822c530196169";
        assert_eq!(hmac_sha256_hex(&[], secret), expected);
    }

    #[test]
    fn cross_tool_parity_check() {
        let expected = "dc46983557fea127b43af721467eb9b3fde2338fe3e14f51952aa8478c13d355";
        assert_eq!(hmac_sha256_hex(b"body", b"secret"), expected);
    }

    #[tokio::test]
    async fn webhook_401_sets_degraded_and_records_failure() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/hook"))
            .respond_with(ResponseTemplate::new(401))
            .expect(1)
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let deadletter = dir.path().join("inbound-deadletter.log");
        let app = AppConfig {
            name: "unauth".into(),
            webhook_url: format!("{}/hook", server.uri()),
            auth_header: None,
            bypass_header: None,
            phones: None,
        };
        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(false));
        let router = WebhookRouter::with_deadletter_path(vec![app], deadletter.clone())
            .with_observability(degraded.clone(), observed.clone());
        router.forward(&plain_msg("bad-auth")).await;
        assert_eq!(degraded.current().as_deref(), Some(WEBHOOK_AUTH_REJECTED));
        assert_eq!(observed.webhook_reachable(), Some(false));
    }

    #[tokio::test]
    async fn webhook_2xx_clears_auth_rejected_flag() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/hook"))
            .respond_with(ResponseTemplate::new(401))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(wm_path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let deadletter = dir.path().join("inbound-deadletter.log");
        let app = AppConfig {
            name: "recover".into(),
            webhook_url: format!("{}/hook", server.uri()),
            auth_header: None,
            bypass_header: None,
            phones: None,
        };
        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(false));
        let router = WebhookRouter::with_deadletter_path(vec![app], deadletter.clone())
            .with_observability(degraded.clone(), observed.clone());

        router.forward(&plain_msg("first")).await;
        assert_eq!(degraded.current().as_deref(), Some(WEBHOOK_AUTH_REJECTED));

        router.forward(&plain_msg("second")).await;
        assert_eq!(degraded.current(), None);
        assert_eq!(observed.webhook_reachable(), Some(true));
    }

    #[tokio::test]
    async fn honors_phone_filter() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let deadletter = dir.path().join("inbound-deadletter.log");
        let app = AppConfig {
            name: "filtered".into(),
            webhook_url: format!("{}/hook", server.uri()),
            auth_header: None,
            bypass_header: None,
            phones: Some(vec!["+19999999999".into()]),
        };
        let router = WebhookRouter::with_deadletter_path(vec![app], deadletter.clone());
        router.forward(&plain_msg("not-for-you")).await;
    }

    #[tokio::test]
    async fn forwards_each_variant_shape_end_to_end() {
        // Integration: the forwarder emits the right shape for every variant.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(wm_path("/hook"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let dir = tempdir().unwrap();
        let deadletter = dir.path().join("inbound-deadletter.log");
        let app = AppConfig {
            name: "multi".into(),
            webhook_url: format!("{}/hook", server.uri()),
            auth_header: None,
            bypass_header: None,
            phones: None,
        };
        let router = WebhookRouter::with_deadletter_path(vec![app], deadletter);

        router.forward(&plain_msg("m")).await;
        router.forward(&tapback_event()).await;
        router.forward(&attachment_event()).await;
        router.forward(&read_receipt_event()).await;
        router.forward(&edited_event()).await;
        router.forward(&unsent_event()).await;

        let received = server.received_requests().await.expect("requests recorded");
        assert_eq!(received.len(), 6);
        let events: Vec<String> = received
            .iter()
            .map(|r| {
                let v: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
                v["event"].as_str().unwrap().to_string()
            })
            .collect();
        assert_eq!(
            events,
            vec![
                "message_inbound",
                "tapback_inbound",
                "attachment_inbound",
                "read_receipt",
                "message_edited",
                "message_unsent",
            ]
        );
    }
}
