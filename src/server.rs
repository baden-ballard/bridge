use reqwest::Client;
use serde::Serialize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tracing::{error, info, warn};

use crate::bluebubbles::{
    one_to_one_chat_guid, BlueBubblesClient, BlueBubblesError, VALID_REACTIONS,
};
use crate::degraded::{DegradedState, SUPABASE_SCHEMA_INCOMPATIBLE};
use crate::effects::{effect_id_for_label, known_labels};
use crate::observability::ObservedState;
use crate::sender;
use crate::watcher;

/// Time we give Messages.app to flush the outbound attachment row to
/// chat.db after BB reports a successful dispatch. Empirically ~600ms in
/// live testing — 1s is a comfortable margin before falling back to the
/// "not verified" error path.
const CHAT_DB_VERIFY_GRACE: Duration = Duration::from_millis(1000);

/// How long a `/health` response is cached before recomputing the
/// subsystem-query portions (queue depth). Two calls within this window
/// return the same bytes.
const HEALTH_CACHE_TTL: Duration = Duration::from_secs(2);

/// Everything `/health` needs to render its response.
pub struct HealthContext {
    pub version: String,
    pub started_at: Instant,
    pub degraded: Arc<DegradedState>,
    pub observed: Arc<ObservedState>,
    pub supabase: Option<SupabaseHealthClient>,
}

/// Queries Supabase for queue-depth / dead-letter counts when `/health`
/// requests them. Held by `HealthContext` — `None` when `[supabase]` is
/// unconfigured.
#[derive(Clone)]
pub struct SupabaseHealthClient {
    client: Client,
    url: String,
    service_role_key: String,
}

impl SupabaseHealthClient {
    pub fn new(url: String, service_role_key: String) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            client,
            url,
            service_role_key,
        }
    }

    /// Returns `(outbound_queue_depth, dead_lettered_count)`. Either is
    /// `None` on query failure; `/health` serializes those as JSON null.
    pub async fn queue_stats(&self) -> (Option<i64>, Option<i64>) {
        let depth = self
            .count(&[
                ("direction", "eq.outbound"),
                ("delivered_at", "is.null"),
                ("dead_lettered_at", "is.null"),
            ])
            .await;
        let dead = self
            .count(&[("dead_lettered_at", "not.is.null")])
            .await;
        (depth, dead)
    }

    async fn count(&self, filters: &[(&str, &str)]) -> Option<i64> {
        // PostgREST exact count: send `Prefer: count=exact` + `select=id`
        // with `limit=0`. The count lives in Content-Range: `0-0/<n>`.
        let url = format!("{}/rest/v1/messages", self.url);
        let mut query: Vec<(&str, &str)> =
            vec![("select", "id"), ("limit", "0")];
        query.extend_from_slice(filters);
        let resp = self
            .client
            .get(&url)
            .header("apikey", &self.service_role_key)
            .header("Authorization", format!("Bearer {}", self.service_role_key))
            .header("Prefer", "count=exact")
            .query(&query)
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let range = resp
            .headers()
            .get("content-range")?
            .to_str()
            .ok()?
            .to_string();
        range.split('/').nth(1)?.parse::<i64>().ok()
    }
}

/// Cached `/health` payload. Recomputed when older than `HEALTH_CACHE_TTL`.
struct HealthCache {
    computed_at: Instant,
    body: String,
}

pub struct Server {
    host: String,
    port: u16,
    chat_db_path: PathBuf,
    health_ctx: Arc<HealthContext>,
    health_cache: Arc<tokio::sync::Mutex<Option<HealthCache>>>,
    /// BlueBubbles client — `Some` iff `[bluebubbles]` is configured.
    /// Drives `/react`, `/typing`, and the group-create path inside
    /// `/send-group`. When `None`, the three Bluebubbles-only routes
    /// return 503 and `/send-group` falls back to GUI automation.
    bluebubbles: Option<Arc<BlueBubblesClient>>,
}

impl Server {
    pub fn new(
        host: String,
        port: u16,
        chat_db_path: PathBuf,
        health_ctx: Arc<HealthContext>,
    ) -> Self {
        Self {
            host,
            port,
            chat_db_path,
            health_ctx,
            health_cache: Arc::new(tokio::sync::Mutex::new(None)),
            bluebubbles: None,
        }
    }

    pub fn with_bluebubbles(mut self, client: Option<Arc<BlueBubblesClient>>) -> Self {
        self.bluebubbles = client;
        self
    }

    /// Start the HTTP server in the background.
    pub async fn start(self) -> anyhow::Result<()> {
        let addr = format!("{}:{}", self.host, self.port);
        let listener = TcpListener::bind(&addr).await?;
        info!(addr = %addr, "HTTP server listening");

        let chat_db_path = Arc::new(self.chat_db_path);
        let health_ctx = self.health_ctx;
        let health_cache = self.health_cache;
        let bluebubbles = self.bluebubbles;

        loop {
            let (mut stream, peer) = listener.accept().await?;
            let db_path = chat_db_path.clone();
            let ctx = health_ctx.clone();
            let cache = health_cache.clone();
            let bb = bluebubbles.clone();

            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = match stream.read(&mut buf).await {
                    Ok(n) => n,
                    Err(e) => {
                        error!(error = %e, "Failed to read request");
                        return;
                    }
                };

                let request = String::from_utf8_lossy(&buf[..n]);

                // Parse HTTP request line
                let first_line = request.lines().next().unwrap_or("");
                let parts: Vec<&str> = first_line.split_whitespace().collect();

                let (method, path) = match parts.as_slice() {
                    [method, path, ..] => (*method, *path),
                    _ => {
                        let _ = send_response(&mut stream, 400, r#"{"error":"Bad request"}"#).await;
                        return;
                    }
                };

                // Extract body (after double newline)
                let body = request
                    .split("\r\n\r\n")
                    .nth(1)
                    .or_else(|| request.split("\n\n").nth(1))
                    .unwrap_or("");

                let response = match (method, path) {
                    ("POST", "/send") => handle_send(body, &db_path, bb.as_deref()).await,
                    ("POST", "/send-group") => {
                        handle_send_group(body, &db_path, bb.as_deref()).await
                    }
                    ("POST", "/react") => handle_react(body, bb.as_deref()).await,
                    ("POST", "/typing") => handle_typing(body, bb.as_deref()).await,
                    ("POST", "/mark-read") => handle_mark_read(body, bb.as_deref()).await,
                    ("GET", "/health") => {
                        let body = render_health(&ctx, &cache).await;
                        Ok((200, body))
                    }
                    _ => Ok((404, r#"{"error":"Not found"}"#.to_string())),
                };

                match response {
                    Ok((status, body)) => {
                        let _ = send_response(&mut stream, status, &body).await;
                    }
                    Err(e) => {
                        error!(peer = %peer, error = %e, "Request handler error");
                        let _ = send_response(
                            &mut stream,
                            500,
                            &format!(r#"{{"error":"{}"}}"#, e.to_string().replace('"', "\\\""))
                        ).await;
                    }
                }
            });
        }
    }
}

async fn send_response(
    stream: &mut tokio::net::TcpStream,
    status: u16,
    body: &str,
) -> anyhow::Result<()> {
    let status_text = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        _ => "Unknown",
    };

    let response = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        status, status_text, body.len(), body
    );

    stream.write_all(response.as_bytes()).await?;
    Ok(())
}

// ---------------------------------------------------------------------
// /health response
// ---------------------------------------------------------------------

#[derive(Debug, Serialize)]
struct HealthResponse {
    ok: bool,
    version: String,
    uptime_s: u64,
    last_chat_db_poll_ago_s: Option<u64>,
    last_outbound_send_ago_s: Option<u64>,
    chat_db_readable: bool,
    webhook_reachable: Option<bool>,
    supabase_reachable: Option<bool>,
    outbound_queue_depth: Option<i64>,
    dead_lettered_count: Option<i64>,
    degraded_reason: Option<String>,
}

/// Build the /health JSON. Returns cached bytes when the cache is fresh
/// (< HEALTH_CACHE_TTL old) so a noisy poller can't hammer Supabase.
async fn render_health(
    ctx: &HealthContext,
    cache: &tokio::sync::Mutex<Option<HealthCache>>,
) -> String {
    {
        let guard = cache.lock().await;
        if let Some(ref entry) = *guard {
            if entry.computed_at.elapsed() < HEALTH_CACHE_TTL {
                return entry.body.clone();
            }
        }
    }

    let body = compute_health(ctx).await;

    let mut guard = cache.lock().await;
    *guard = Some(HealthCache {
        computed_at: Instant::now(),
        body: body.clone(),
    });
    body
}

async fn compute_health(ctx: &HealthContext) -> String {
    let uptime_s = ctx.started_at.elapsed().as_secs();
    let now = Instant::now();

    let last_chat_db_poll_ago_s = ctx
        .observed
        .last_chat_db_poll
        .read()
        .ok()
        .and_then(|g| *g)
        .map(|t| now.saturating_duration_since(t).as_secs());
    let last_outbound_send_ago_s = ctx
        .observed
        .last_outbound_send
        .read()
        .ok()
        .and_then(|g| *g)
        .map(|t| now.saturating_duration_since(t).as_secs());

    let chat_db_readable = *ctx.observed.chat_db_readable.read().expect("lock poisoned");
    let webhook_reachable = ctx.observed.webhook_reachable();
    let supabase_reachable = *ctx.observed.supabase_reachable.read().expect("lock poisoned");
    let degraded_reason = ctx.degraded.current();

    // Queue stats: skip entirely if Supabase is unconfigured OR if we
    // know the schema is incompatible — don't issue queries that will 4xx.
    let schema_incompatible =
        degraded_reason.as_deref() == Some(SUPABASE_SCHEMA_INCOMPATIBLE);
    let (outbound_queue_depth, dead_lettered_count) = match &ctx.supabase {
        Some(sb) if !schema_incompatible => sb.queue_stats().await,
        _ => (None, None),
    };

    let resp = HealthResponse {
        ok: degraded_reason.is_none(),
        version: ctx.version.clone(),
        uptime_s,
        last_chat_db_poll_ago_s,
        last_outbound_send_ago_s,
        chat_db_readable,
        webhook_reachable,
        supabase_reachable,
        outbound_queue_depth,
        dead_lettered_count,
        degraded_reason,
    };

    serde_json::to_string(&resp).unwrap_or_else(|_| {
        r#"{"ok":false,"error":"health serialization failed"}"#.to_string()
    })
}

// ---------------------------------------------------------------------
// /send and /send-group
// ---------------------------------------------------------------------

/// POST /send
///
/// Text-only form (unchanged, routed through AppleScript):
///   `{"phone": "+15551234567", "text": "Hello!"}`
///
/// Inline reply / send-with-effect (routes through BlueBubbles):
///   `{"phone": "+1...", "text": "...", "reply_to_message_id": "<GUID>"}`
///   `{"phone": "+1...", "text": "...", "effect": "fireworks"}`
///   Both fields together are valid and land in a single BB call.
///
/// Text-plus-attachment form (routes through BlueBubbles):
///   `{"phone": "+1...", "text": "optional", "attachment": { ... }}`
///
/// The `attachment` object has a `source` of `"url"`, `"path"`, or
/// `"base64"` plus the corresponding data field. See
/// `AttachmentRequest` / `assemble_attachment_bytes` for specifics.
/// `attachment` + `reply_to_message_id` or `effect` is rejected at the
/// endpoint boundary (BB's `/message/attachment` route does not accept
/// those fields); callers must split the send.
/// `attachment` present + `[bluebubbles]` unconfigured → 503 with a
/// specific error string so callers can distinguish from generic "BB
/// not configured" responses.
async fn handle_send(
    body: &str,
    chat_db_path: &PathBuf,
    bluebubbles: Option<&BlueBubblesClient>,
) -> anyhow::Result<(u16, String)> {
    #[derive(serde::Deserialize)]
    struct SendRequest {
        phone: String,
        #[serde(default)]
        text: Option<String>,
        #[serde(default)]
        attachment: Option<AttachmentRequest>,
        #[serde(default)]
        reply_to_message_id: Option<String>,
        #[serde(default)]
        reply_to_part_index: Option<u32>,
        #[serde(default)]
        effect: Option<String>,
    }

    let req: SendRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(e) => {
            return Ok((400, format!(r#"{{"error":"Invalid JSON: {}"}}"#, e)));
        }
    };

    if req.phone.is_empty() {
        return Ok((400, r#"{"error":"phone is required"}"#.to_string()));
    }

    let text_present = req.text.as_ref().map(|t| !t.is_empty()).unwrap_or(false);
    let reply_present = req
        .reply_to_message_id
        .as_ref()
        .map(|s| !s.is_empty())
        .unwrap_or(false);
    let effect_present = req.effect.as_ref().map(|s| !s.is_empty()).unwrap_or(false);
    let attachment_present = req.attachment.is_some();

    // BB's `/message/attachment` route doesn't accept selectedMessageGuid
    // or effectId — catch the combo at the Bridge boundary with a clear
    // error rather than letting BB 400 on its own.
    if attachment_present && (reply_present || effect_present) {
        return Ok((
            400,
            r#"{"error":"attachment cannot be combined with reply_to_message_id or effect in a single send"}"#
                .to_string(),
        ));
    }

    // Validate effect label early — applies to any path that routes
    // through BB's /message/text. Unknown labels get a 400 with the list
    // of accepted labels so callers can self-correct.
    if effect_present {
        let label = req.effect.as_deref().unwrap_or("");
        if effect_id_for_label(label).is_none() {
            let valid = serde_json::to_string(&known_labels()).unwrap_or_else(|_| "[]".into());
            return Ok((
                400,
                format!(
                    r#"{{"error":"unknown effect: {}","valid":{}}}"#,
                    label.replace('"', "\\\""),
                    valid,
                ),
            ));
        }
    }

    // Inline reply / send-with-effect routes through BB's /message/text.
    if !attachment_present && (reply_present || effect_present) {
        if !text_present {
            return Ok((
                400,
                r#"{"error":"text is required when sending a reply or effect"}"#.to_string(),
            ));
        }
        let bb = match bluebubbles {
            Some(c) => c,
            None => {
                let msg = if reply_present {
                    r#"{"error":"bluebubbles not configured — inline replies unavailable"}"#
                } else {
                    r#"{"error":"bluebubbles not configured — send effects unavailable"}"#
                };
                return Ok((503, msg.to_string()));
            }
        };

        let chat_guid = one_to_one_chat_guid(&req.phone);
        let text = req.text.clone().unwrap_or_default();
        let effect_id = req
            .effect
            .as_deref()
            .and_then(effect_id_for_label);

        info!(
            phone = %req.phone,
            chat_guid = %chat_guid,
            reply_to = req.reply_to_message_id.as_deref().unwrap_or(""),
            effect = req.effect.as_deref().unwrap_or(""),
            "API: sending via BlueBubbles /message/text"
        );

        // Snapshot ROWID before the POST so the v1.9.9 hang fallback
        // (`outbound_text_exists_in_chat_since`) has a cursor to look
        // past if BB never closes the HTTP response.
        let rowid_before = {
            let db = chat_db_path.clone();
            let cg = chat_guid.clone();
            tokio::task::spawn_blocking(move || watcher::max_outbound_rowid_for_chat(&db, &cg))
                .await?
                .unwrap_or(0)
        };

        let send_result = bb
            .send_text_with_options(
                &chat_guid,
                &text,
                req.reply_to_message_id.as_deref(),
                req.reply_to_part_index,
                effect_id,
            )
            .await;

        return match send_result {
            Ok(()) => Ok((200, r#"{"success":true}"#.to_string())),
            Err(e) if e.is_timeout() => {
                // BB v1.9.9 hang workaround — same pattern as the
                // attachment path. Give Messages.app a beat to flush
                // the row, then check chat.db for any new outbound
                // message in this chat past the pre-POST cursor.
                tokio::time::sleep(CHAT_DB_VERIFY_GRACE).await;
                let verified = {
                    let db = chat_db_path.clone();
                    let cg = chat_guid.clone();
                    tokio::task::spawn_blocking(move || {
                        watcher::outbound_text_exists_in_chat_since(&db, &cg, rowid_before)
                    })
                    .await?
                    .unwrap_or(false)
                };
                if verified {
                    tracing::debug!(
                        chat_guid = %chat_guid,
                        rowid_before,
                        "BlueBubbles hung the HTTP response but text send verified via chat.db"
                    );
                    Ok((200, r#"{"success":true,"verified_via":"chat_db"}"#.to_string()))
                } else {
                    error!(
                        chat_guid = %chat_guid,
                        rowid_before,
                        "BlueBubbles /message/text send timed out and chat.db shows no matching outbound row"
                    );
                    Ok((
                        502,
                        r#"{"error":"bluebubbles did not confirm delivery within 15s and chat.db shows no outbound message — send likely failed"}"#.to_string(),
                    ))
                }
            }
            Err(e) => {
                error!(error = %e, "BlueBubbles /message/text failed");
                Ok(bb_api_error_response(e))
            }
        };
    }

    // No attachment, no reply, no effect: existing AppleScript text path.
    if !attachment_present {
        if !text_present {
            return Ok((
                400,
                r#"{"error":"text or attachment is required"}"#.to_string(),
            ));
        }
        let text = req.text.clone().unwrap_or_default();
        info!(phone = %req.phone, "API: sending message");
        let phone = req.phone.clone();
        let db_path = chat_db_path.clone();
        // HTTP /send plain text intentionally stays AppleScript-only even
        // when BB is configured: the existing
        // `send_without_reply_to_uses_applescript_path_zero_bb_hits` test
        // pins this invariant. W3's BB routing is applied on the
        // Supabase outbound worker, which is the dating-app's primary
        // outbound path.
        let result = tokio::task::spawn_blocking(move || {
            sender::send_message_via_osascript(&db_path, &phone, &text)
        })
        .await?;
        return match result {
            Ok(()) => Ok((200, r#"{"success":true}"#.to_string())),
            Err(e) => {
                error!(phone = %req.phone, error = %e, "API: send failed");
                Ok((
                    500,
                    format!(
                        r#"{{"error":"Send failed: {}"}}"#,
                        e.to_string().replace('"', "\\\"")
                    ),
                ))
            }
        };
    }

    // Attachment path — requires BB.
    let bb = match bluebubbles {
        Some(c) => c,
        None => {
            return Ok((
                503,
                r#"{"error":"bluebubbles not configured — attachments unavailable"}"#
                    .to_string(),
            ));
        }
    };
    let att_req = req.attachment.unwrap();

    let assembled = match assemble_attachment_bytes(&att_req, bb.max_attachment_bytes()).await {
        Ok(a) => a,
        Err(e) => return Ok(e.into_response()),
    };

    let chat_guid = one_to_one_chat_guid(&req.phone);
    info!(
        phone = %req.phone,
        source = %att_req.source,
        filename = %assembled.filename,
        mime = %assembled.mime_type,
        size_bytes = assembled.bytes.len(),
        "API: sending attachment via BlueBubbles"
    );

    // Capture the max outbound ROWID for this chat BEFORE the POST. If
    // BB v1.9.9 hangs the HTTP response after a successful send, we use
    // this cursor to detect the new row and treat the hang as success.
    let rowid_before = {
        let db = chat_db_path.clone();
        let cg = chat_guid.clone();
        tokio::task::spawn_blocking(move || watcher::max_outbound_rowid_for_chat(&db, &cg))
            .await?
            .unwrap_or(0)
    };

    let send_result = bb
        .send_attachment(
            &chat_guid,
            assembled.bytes,
            &assembled.filename,
            &assembled.mime_type,
        )
        .await;

    let mut verified_via_chat_db = false;
    if let Err(e) = send_result {
        if e.is_timeout() {
            // BB v1.9.9 HTTP-hang workaround: the send likely succeeded
            // but BB never closed the response. Give Messages.app a beat
            // to flush the row, then check chat.db.
            tokio::time::sleep(CHAT_DB_VERIFY_GRACE).await;
            let verified = {
                let db = chat_db_path.clone();
                let cg = chat_guid.clone();
                tokio::task::spawn_blocking(move || {
                    watcher::outbound_attachment_exists_in_chat_since(&db, &cg, rowid_before)
                })
                .await?
                .unwrap_or(false)
            };
            if verified {
                tracing::debug!(
                    chat_guid = %chat_guid,
                    rowid_before,
                    "BlueBubbles hung the HTTP response but send verified via chat.db"
                );
                verified_via_chat_db = true;
            } else {
                error!(
                    chat_guid = %chat_guid,
                    rowid_before,
                    "BlueBubbles attachment send timed out and chat.db shows no matching outbound row"
                );
                return Ok((
                    502,
                    r#"{"error":"bluebubbles did not confirm delivery within 15s and chat.db shows no outbound message — send likely failed"}"#.to_string(),
                ));
            }
        } else {
            error!(error = %e, "BlueBubbles send_attachment failed");
            return Ok(bb_api_error_response(e));
        }
    }

    // Optional text alongside attachment: send via AppleScript as a
    // follow-up message to the same thread. Attachment succeeded, so
    // text failures surface as a 207-ish partial-success in the body
    // rather than flipping the overall status to 5xx.
    if text_present {
        let phone = req.phone.clone();
        let text = req.text.clone().unwrap_or_default();
        let db_path = chat_db_path.clone();
        // Attachment+text: BB already handled the attachment above; the
        // text follow-up takes the AppleScript path so it threads onto
        // the same conversation Messages.app just opened.
        let text_result = tokio::task::spawn_blocking(move || {
            sender::send_message_via_osascript(&db_path, &phone, &text)
        })
        .await?;
        if let Err(e) = text_result {
            error!(phone = %req.phone, error = %e, "API: attachment sent but text follow-up failed");
            let verified_field = if verified_via_chat_db {
                r#","verified_via":"chat_db""#
            } else {
                ""
            };
            return Ok((
                200,
                format!(
                    r#"{{"success":true,"attachment_sent":true,"text_sent":false,"text_error":"{}"{}}}"#,
                    e.to_string().replace('"', "\\\""),
                    verified_field,
                ),
            ));
        }
        let verified_field = if verified_via_chat_db {
            r#","verified_via":"chat_db""#
        } else {
            ""
        };
        return Ok((
            200,
            format!(
                r#"{{"success":true,"attachment_sent":true,"text_sent":true{}}}"#,
                verified_field
            ),
        ));
    }

    if verified_via_chat_db {
        Ok((200, r#"{"success":true,"verified_via":"chat_db"}"#.to_string()))
    } else {
        Ok((200, r#"{"success":true}"#.to_string()))
    }
}

/// Parsed `attachment` sub-object of the `/send` request body. `source`
/// selects which of `url` / `path` / `data` is consulted.
#[derive(Debug, serde::Deserialize)]
struct AttachmentRequest {
    source: String,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    data: Option<String>,
    #[serde(default)]
    filename: Option<String>,
    #[serde(default)]
    mime_type: Option<String>,
}

/// Bytes + metadata after resolving the caller's `source`.
struct AssembledAttachment {
    bytes: Vec<u8>,
    filename: String,
    mime_type: String,
}

/// Thin wrapper around the three HTTP error shapes assembly can produce.
struct AttachmentError {
    status: u16,
    body: String,
}

impl AttachmentError {
    fn into_response(self) -> (u16, String) {
        (self.status, self.body)
    }

    fn bad_request(msg: &str) -> Self {
        Self {
            status: 400,
            body: format!(r#"{{"error":"{}"}}"#, msg.replace('"', "\\\"")),
        }
    }

    fn payload_too_large(cap: u64) -> Self {
        Self {
            status: 413,
            body: format!(
                r#"{{"error":"attachment exceeds max_attachment_bytes={}"}}"#,
                cap
            ),
        }
    }

    fn fetch_failed(msg: &str) -> Self {
        Self {
            status: 502,
            body: format!(
                r#"{{"error":"attachment fetch failed: {}"}}"#,
                msg.replace('"', "\\\"")
            ),
        }
    }
}

/// Pulls the attachment bytes from whichever `source` the caller chose,
/// enforcing `max_bytes` along the way (URLs abort mid-stream, local
/// paths fail fast on file size, base64 checks the decoded length).
/// Also fills in `filename` and `mime_type` from the caller first, then
/// by sniffing the bytes, then by inferring from the filename.
async fn assemble_attachment_bytes(
    req: &AttachmentRequest,
    max_bytes: u64,
) -> Result<AssembledAttachment, AttachmentError> {
    let bytes = match req.source.as_str() {
        "url" => {
            let url = req.url.as_deref().ok_or_else(|| {
                AttachmentError::bad_request(
                    "attachment.url is required when source=url",
                )
            })?;
            fetch_url_bytes(url, max_bytes).await?
        }
        "path" => {
            let path = req.path.as_deref().ok_or_else(|| {
                AttachmentError::bad_request(
                    "attachment.path is required when source=path",
                )
            })?;
            read_path_bytes(path, max_bytes).await?
        }
        "base64" => {
            let data = req.data.as_deref().ok_or_else(|| {
                AttachmentError::bad_request(
                    "attachment.data is required when source=base64",
                )
            })?;
            decode_base64_bytes(data, max_bytes)?
        }
        other => {
            return Err(AttachmentError::bad_request(&format!(
                "source must be one of: url, path, base64 (got {other})"
            )));
        }
    };

    // Resolve filename. Caller-supplied wins. URL fallback: the trailing
    // path segment. Path fallback: the basename. Base64 fallback: a
    // generic name — callers really should pass `filename` with base64.
    let filename = req
        .filename
        .clone()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| match req.source.as_str() {
            "url" => req
                .url
                .as_deref()
                .and_then(filename_from_url)
                .unwrap_or_else(|| "attachment.bin".to_string()),
            "path" => req
                .path
                .as_deref()
                .and_then(filename_from_path)
                .unwrap_or_else(|| "attachment.bin".to_string()),
            _ => "attachment.bin".to_string(),
        });

    // MIME: caller-supplied > sniff bytes > extension fallback.
    let mime_type = if let Some(m) = req
        .mime_type
        .clone()
        .filter(|s| !s.is_empty())
    {
        m
    } else if let Some(kind) = infer::get(&bytes) {
        kind.mime_type().to_string()
    } else {
        mime_from_extension(&filename).to_string()
    };

    Ok(AssembledAttachment {
        bytes,
        filename,
        mime_type,
    })
}

/// Dedicated reqwest client for attachment URL fetches — isolated from
/// the shared `/health` client so timeouts/UA here don't affect other
/// subsystems. 30s timeout matches the task spec.
fn attachment_fetch_client() -> Client {
    Client::builder()
        .timeout(Duration::from_secs(30))
        .user_agent(concat!("bridge/", env!("CARGO_PKG_VERSION")))
        .build()
        .unwrap_or_else(|_| Client::new())
}

async fn fetch_url_bytes(url: &str, max_bytes: u64) -> Result<Vec<u8>, AttachmentError> {
    let client = attachment_fetch_client();
    let resp = client
        .get(url)
        .send()
        .await
        .map_err(|e| AttachmentError::fetch_failed(&e.to_string()))?;

    let status = resp.status();
    if !status.is_success() {
        return Err(AttachmentError::fetch_failed(&format!(
            "upstream {} {}",
            status.as_u16(),
            url
        )));
    }

    // Pre-flight Content-Length check: abort before reading a single
    // byte when the server advertises a size over the cap. Real work is
    // still streamed so we enforce the cap even when CL is missing or
    // dishonest.
    if let Some(cl) = resp.content_length() {
        if cl > max_bytes {
            return Err(AttachmentError::payload_too_large(max_bytes));
        }
    }

    use futures_util::StreamExt;
    let mut stream = resp.bytes_stream();
    let mut buf: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| AttachmentError::fetch_failed(&e.to_string()))?;
        if (buf.len() as u64).saturating_add(chunk.len() as u64) > max_bytes {
            return Err(AttachmentError::payload_too_large(max_bytes));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

async fn read_path_bytes(path: &str, max_bytes: u64) -> Result<Vec<u8>, AttachmentError> {
    let meta = match tokio::fs::metadata(path).await {
        Ok(m) => m,
        Err(e) => {
            return Err(AttachmentError::bad_request(&format!(
                "attachment.path: {} ({})",
                path, e
            )));
        }
    };
    if !meta.is_file() {
        return Err(AttachmentError::bad_request(&format!(
            "attachment.path is not a regular file: {path}"
        )));
    }
    if meta.len() > max_bytes {
        return Err(AttachmentError::payload_too_large(max_bytes));
    }
    tokio::fs::read(path)
        .await
        .map_err(|e| AttachmentError::bad_request(&format!("read {path}: {e}")))
}

fn decode_base64_bytes(
    data: &str,
    max_bytes: u64,
) -> Result<Vec<u8>, AttachmentError> {
    use base64::Engine;
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(data.as_bytes())
        .map_err(|e| {
            AttachmentError::bad_request(&format!("attachment.data is not valid base64: {e}"))
        })?;
    if decoded.len() as u64 > max_bytes {
        return Err(AttachmentError::payload_too_large(max_bytes));
    }
    Ok(decoded)
}

fn filename_from_url(url: &str) -> Option<String> {
    // Strip query/fragment, then take the last `/`-separated segment.
    let no_query = url.split(['?', '#']).next().unwrap_or(url);
    let seg = no_query.rsplit('/').next().unwrap_or("");
    if seg.is_empty() {
        None
    } else {
        Some(seg.to_string())
    }
}

fn filename_from_path(path: &str) -> Option<String> {
    std::path::Path::new(path)
        .file_name()
        .and_then(|s| s.to_str())
        .map(|s| s.to_string())
}

/// Very small extension→MIME map — only used when both the caller and
/// `infer` come up empty. Anything unknown falls back to
/// `application/octet-stream`, which BB accepts fine.
fn mime_from_extension(filename: &str) -> &'static str {
    let ext = std::path::Path::new(filename)
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    match ext.as_str() {
        "gif" => "image/gif",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "heic" => "image/heic",
        "mp4" | "m4v" => "video/mp4",
        "mov" => "video/quicktime",
        "pdf" => "application/pdf",
        "txt" => "text/plain",
        _ => "application/octet-stream",
    }
}

/// POST /send-group
/// {"phones": ["+15551234567", "+15555550100"], "text": "Hello group!"}
///
/// When `[bluebubbles]` is configured AND no existing chat for this set of
/// participants is in chat.db, Bridge creates the chat via BB's REST API
/// (replacing the fragile keystroke-automation path). If the group already
/// exists, or BB is unconfigured, falls back to the existing AppleScript
/// sender.
async fn handle_send_group(
    body: &str,
    chat_db_path: &PathBuf,
    bluebubbles: Option<&BlueBubblesClient>,
) -> anyhow::Result<(u16, String)> {
    #[derive(serde::Deserialize)]
    struct SendGroupRequest {
        phones: Vec<String>,
        text: String,
    }

    let req: SendGroupRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(e) => {
            return Ok((400, format!(r#"{{"error":"Invalid JSON: {}"}}"#, e)));
        }
    };

    if req.phones.is_empty() || req.text.is_empty() {
        return Ok((
            400,
            r#"{"error":"phones (array) and text are required"}"#.to_string(),
        ));
    }

    info!(recipients = ?req.phones, bluebubbles = bluebubbles.is_some(), "API: sending group message");

    // When BB is configured:
    //   - Existing group chat → route the send through BB's `/message/text`
    //     against the chat.db `guid`. No Messages.app activation. (W4)
    //   - No existing chat → BB creates the chat AND sends the first
    //     message atomically (BB's private-API chat/new requires a
    //     `message` field).
    // On BB success in either branch we return immediately. The
    // AppleScript path only runs when BB is unconfigured or BB failed.
    let mut created_guid: Option<String> = None;
    let mut bb_handled_send = false;
    if let Some(bb) = bluebubbles {
        let existing = {
            let db = chat_db_path.clone();
            let phones = req.phones.clone();
            tokio::task::spawn_blocking(move || sender::find_group_chat_full(&db, &phones))
                .await?
        };
        match existing {
            Ok(Some(info)) => {
                info!(chat = %info.chat_identifier, guid = %info.guid, "Existing group chat found; routing through BB");
                match bb
                    .send_text_with_options(&info.guid, &req.text, None, None, None)
                    .await
                {
                    Ok(()) => {
                        info!(guid = %info.guid, "BlueBubbles: sent to existing group chat");
                        bb_handled_send = true;
                    }
                    Err(e) => {
                        warn!(error = %e, "BlueBubbles existing-group send failed; falling back to AppleScript");
                    }
                }
            }
            Ok(None) => {
                // W5: BB's chat/new is iMessage-only. Calling it for a
                // mixed-OS or unknown-history participant set causes BB to
                // return 200 OK while silently dropping the message (BB
                // issue #685). Gate the call on chat.db capability — only
                // call BB when every participant has confirmed iMessage
                // history. Otherwise route directly to the GUI fallback.
                let cap = {
                    let db = chat_db_path.clone();
                    let phones = req.phones.clone();
                    tokio::task::spawn_blocking(move || {
                        sender::group_create_capability(&db, &phones)
                    })
                    .await?
                };
                if !cap.unknown_phones.is_empty() {
                    warn!(
                        unknowns = ?cap.unknown_phones,
                        "unknown service for participant(s) in /send-group; falling back to GUI"
                    );
                }
                if cap.all_imessage {
                    match bb.create_chat(&req.phones, &req.text).await {
                        Ok(info) => {
                            info!(guid = %info.guid, "BlueBubbles: group chat created and first message sent");
                            created_guid = Some(info.guid);
                            bb_handled_send = true;
                        }
                        Err(e) => {
                            error!(error = %e, "BlueBubbles group-create failed; falling back to GUI automation");
                        }
                    }
                } else {
                    info!(
                        sms = ?cap.sms_phones,
                        unknown = ?cap.unknown_phones,
                        "Mixed-OS or unknown participant detected; skipping BB and routing /send-group to GUI fallback"
                    );
                }
            }
            Err(e) => {
                error!(error = %e, "chat.db lookup failed; proceeding to AppleScript path");
            }
        }
    }

    if bb_handled_send {
        let body = match created_guid {
            Some(g) => format!(
                r#"{{"success":true,"chat_guid":"{}"}}"#,
                g.replace('"', "\\\"")
            ),
            None => r#"{"success":true}"#.to_string(),
        };
        return Ok((200, body));
    }

    let phones = req.phones.clone();
    let text = req.text.clone();
    let db_path = chat_db_path.clone();
    let result = tokio::task::spawn_blocking(move || {
        sender::send_group_message(&db_path, &phones, &text)
    })
    .await?;

    match result {
        Ok(()) => Ok((200, r#"{"success":true}"#.to_string())),
        Err(e) => {
            error!(error = %e, "API: group send failed");
            Ok((500, format!(r#"{{"error":"Group send failed: {}"}}"#, e.to_string().replace('"', "\\\""))))
        }
    }
}

// ---------------------------------------------------------------------
// /react (BlueBubbles) and /typing (BlueBubbles)
// ---------------------------------------------------------------------

const BB_UNCONFIGURED: (u16, &str) = (
    503,
    r#"{"error":"bluebubbles not configured"}"#,
);

fn bb_api_error_response(err: BlueBubblesError) -> (u16, String) {
    // BB API errors bubble up as 502 Bad Gateway — the local Bridge is
    // fine, the upstream BB server returned something unusable. Bridge
    // callers should treat this the same way they'd treat any upstream
    // failure. Transport and parse errors also map to 502.
    let msg = err.to_string().replace('"', "\\\"");
    (502, format!(r#"{{"error":"{}"}}"#, msg))
}

/// Resolve the BlueBubbles `chatGuid` for a request. Callers may pass
/// `chat_guid` directly (for group chats where we need the multi-participant
/// GUID) OR `phone` (for 1:1, where the canonical GUID is derivable).
fn resolve_chat_guid(
    chat_guid: Option<&str>,
    phone: Option<&str>,
) -> Result<String, (u16, String)> {
    if let Some(g) = chat_guid.filter(|s| !s.is_empty()) {
        return Ok(g.to_string());
    }
    if let Some(p) = phone.filter(|s| !s.is_empty()) {
        return Ok(one_to_one_chat_guid(p));
    }
    Err((
        400,
        r#"{"error":"chat_guid or phone is required"}"#.to_string(),
    ))
}

/// POST /react
/// { "phone": "+1...", "target_message_id": "<GUID>", "reaction": "loved" }
/// or with a group chat:
/// { "chat_guid": "iMessage;+;chat...", "target_message_id": "...", "reaction": "liked" }
/// Optional `"remove": true` undoes a previously-sent tapback.
async fn handle_react(
    body: &str,
    bluebubbles: Option<&BlueBubblesClient>,
) -> anyhow::Result<(u16, String)> {
    #[derive(serde::Deserialize)]
    struct ReactRequest {
        #[serde(default)]
        phone: Option<String>,
        #[serde(default)]
        chat_guid: Option<String>,
        target_message_id: String,
        reaction: String,
        #[serde(default)]
        remove: bool,
    }

    let bb = match bluebubbles {
        Some(c) => c,
        None => return Ok((BB_UNCONFIGURED.0, BB_UNCONFIGURED.1.to_string())),
    };

    let req: ReactRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(e) => return Ok((400, format!(r#"{{"error":"Invalid JSON: {}"}}"#, e))),
    };

    if req.target_message_id.is_empty() {
        return Ok((
            400,
            r#"{"error":"target_message_id is required"}"#.to_string(),
        ));
    }
    if !VALID_REACTIONS.contains(&req.reaction.as_str()) {
        let valid = serde_json::to_string(VALID_REACTIONS).unwrap_or_else(|_| "[]".into());
        return Ok((
            400,
            format!(
                r#"{{"error":"unknown reaction: {}","valid":{}}}"#,
                req.reaction.replace('"', "\\\""),
                valid,
            ),
        ));
    }

    let chat_guid = match resolve_chat_guid(req.chat_guid.as_deref(), req.phone.as_deref()) {
        Ok(g) => g,
        Err(resp) => return Ok(resp),
    };

    info!(
        chat_guid = %chat_guid,
        target = %req.target_message_id,
        reaction = %req.reaction,
        remove = req.remove,
        "API: tapback"
    );

    match bb
        .send_reaction(&chat_guid, &req.target_message_id, &req.reaction, req.remove)
        .await
    {
        Ok(()) => Ok((200, r#"{"success":true}"#.to_string())),
        Err(e) => {
            error!(error = %e, "BlueBubbles /react failed");
            Ok(bb_api_error_response(e))
        }
    }
}

/// POST /typing
/// { "phone": "+1...", "active": true }
/// or:
/// { "chat_guid": "iMessage;-;+1...", "active": false }
async fn handle_typing(
    body: &str,
    bluebubbles: Option<&BlueBubblesClient>,
) -> anyhow::Result<(u16, String)> {
    #[derive(serde::Deserialize)]
    struct TypingRequest {
        #[serde(default)]
        phone: Option<String>,
        #[serde(default)]
        chat_guid: Option<String>,
        active: bool,
    }

    let bb = match bluebubbles {
        Some(c) => c,
        None => return Ok((BB_UNCONFIGURED.0, BB_UNCONFIGURED.1.to_string())),
    };

    let req: TypingRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(e) => return Ok((400, format!(r#"{{"error":"Invalid JSON: {}"}}"#, e))),
    };

    let chat_guid = match resolve_chat_guid(req.chat_guid.as_deref(), req.phone.as_deref()) {
        Ok(g) => g,
        Err(resp) => return Ok(resp),
    };

    info!(chat_guid = %chat_guid, active = req.active, "API: typing");

    match bb.set_typing(&chat_guid, req.active).await {
        Ok(()) => Ok((200, r#"{"success":true}"#.to_string())),
        Err(e) => {
            error!(error = %e, "BlueBubbles /typing failed");
            Ok(bb_api_error_response(e))
        }
    }
}

/// POST /mark-read
/// { "phone": "+1..." }    OR   { "chat_guid": "iMessage;-;+1..." }
///
/// Mirrors `/react` + `/typing`: 503 when BB unconfigured, 400 when
/// neither `phone` nor `chat_guid` provided, 502 on BB API errors.
async fn handle_mark_read(
    body: &str,
    bluebubbles: Option<&BlueBubblesClient>,
) -> anyhow::Result<(u16, String)> {
    #[derive(serde::Deserialize)]
    struct MarkReadRequest {
        #[serde(default)]
        phone: Option<String>,
        #[serde(default)]
        chat_guid: Option<String>,
    }

    let bb = match bluebubbles {
        Some(c) => c,
        None => return Ok((BB_UNCONFIGURED.0, BB_UNCONFIGURED.1.to_string())),
    };

    let req: MarkReadRequest = match serde_json::from_str(body) {
        Ok(r) => r,
        Err(e) => return Ok((400, format!(r#"{{"error":"Invalid JSON: {}"}}"#, e))),
    };

    let chat_guid = match resolve_chat_guid(req.chat_guid.as_deref(), req.phone.as_deref()) {
        Ok(g) => g,
        Err(resp) => return Ok(resp),
    };

    info!(chat_guid = %chat_guid, "API: mark-read");

    match bb.mark_read(&chat_guid).await {
        Ok(()) => Ok((200, r#"{"success":true}"#.to_string())),
        Err(e) => {
            error!(error = %e, "BlueBubbles /mark-read failed");
            Ok(bb_api_error_response(e))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::degraded::{
        CHAT_DB_UNREADABLE, SUPABASE_AUTH_REJECTED, SUPABASE_SCHEMA_INCOMPATIBLE,
        WEBHOOK_AUTH_REJECTED,
    };
    use std::time::Duration as StdDuration;

    fn make_ctx(supabase: Option<SupabaseHealthClient>, supabase_configured: bool) -> HealthContext {
        HealthContext {
            version: "0.0.0-test".to_string(),
            started_at: Instant::now(),
            degraded: Arc::new(DegradedState::new()),
            observed: Arc::new(ObservedState::new(supabase_configured)),
            supabase,
        }
    }

    fn parse_json(s: &str) -> serde_json::Value {
        serde_json::from_str(s).expect("health response must be valid JSON")
    }

    #[tokio::test]
    async fn health_returns_all_ten_fields() {
        let ctx = make_ctx(None, false);
        let cache = tokio::sync::Mutex::new(None);
        let body = render_health(&ctx, &cache).await;
        let v = parse_json(&body);
        for field in [
            "ok",
            "version",
            "uptime_s",
            "last_chat_db_poll_ago_s",
            "last_outbound_send_ago_s",
            "chat_db_readable",
            "webhook_reachable",
            "supabase_reachable",
            "outbound_queue_depth",
            "dead_lettered_count",
            "degraded_reason",
        ] {
            assert!(v.get(field).is_some(), "missing field: {field}");
        }
    }

    #[tokio::test]
    async fn health_ok_is_true_when_reason_is_none() {
        let ctx = make_ctx(None, false);
        let cache = tokio::sync::Mutex::new(None);
        let body = render_health(&ctx, &cache).await;
        let v = parse_json(&body);
        assert_eq!(v["ok"], serde_json::Value::Bool(true));
        assert!(v["degraded_reason"].is_null());
    }

    #[tokio::test]
    async fn health_ok_is_false_when_reason_is_set() {
        let ctx = make_ctx(None, false);
        ctx.degraded.set(CHAT_DB_UNREADABLE);
        let cache = tokio::sync::Mutex::new(None);
        let body = render_health(&ctx, &cache).await;
        let v = parse_json(&body);
        assert_eq!(v["ok"], serde_json::Value::Bool(false));
        assert_eq!(v["degraded_reason"], CHAT_DB_UNREADABLE);
    }

    #[tokio::test]
    async fn health_surfaces_webhook_auth_rejection() {
        let ctx = make_ctx(None, false);
        ctx.degraded.set(WEBHOOK_AUTH_REJECTED);
        let cache = tokio::sync::Mutex::new(None);
        let body = render_health(&ctx, &cache).await;
        let v = parse_json(&body);
        assert_eq!(v["degraded_reason"], WEBHOOK_AUTH_REJECTED);
    }

    #[tokio::test]
    async fn health_surfaces_supabase_auth_rejection() {
        let ctx = make_ctx(None, false);
        ctx.degraded.set(SUPABASE_AUTH_REJECTED);
        let cache = tokio::sync::Mutex::new(None);
        let body = render_health(&ctx, &cache).await;
        let v = parse_json(&body);
        assert_eq!(v["degraded_reason"], SUPABASE_AUTH_REJECTED);
    }

    #[tokio::test]
    async fn health_queue_depth_null_when_supabase_unconfigured() {
        let ctx = make_ctx(None, false);
        let cache = tokio::sync::Mutex::new(None);
        let body = render_health(&ctx, &cache).await;
        let v = parse_json(&body);
        assert!(v["outbound_queue_depth"].is_null());
        assert!(v["dead_lettered_count"].is_null());
        assert!(v["supabase_reachable"].is_null());
    }

    #[tokio::test]
    async fn health_queue_depth_null_when_schema_incompatible() {
        // Supabase IS configured, but degraded reason says schema is bad:
        // we must NOT issue count queries that would 4xx.
        use wiremock::matchers::{method, path as wm_path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        // Any GET /rest/v1/messages would be a bug here; mount a mock
        // that records zero calls to make the test explicit.
        Mock::given(method("GET"))
            .and(wm_path("/rest/v1/messages"))
            .respond_with(ResponseTemplate::new(500))
            .expect(0)
            .mount(&server)
            .await;

        let sb = SupabaseHealthClient::new(server.uri(), "test-key".to_string());
        let ctx = make_ctx(Some(sb), true);
        ctx.degraded.set(SUPABASE_SCHEMA_INCOMPATIBLE);

        let cache = tokio::sync::Mutex::new(None);
        let body = render_health(&ctx, &cache).await;
        let v = parse_json(&body);
        assert!(v["outbound_queue_depth"].is_null());
        assert!(v["dead_lettered_count"].is_null());
        assert_eq!(v["degraded_reason"], SUPABASE_SCHEMA_INCOMPATIBLE);
    }

    #[tokio::test]
    async fn health_queries_counts_when_supabase_ok() {
        use wiremock::matchers::{method, path as wm_path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        // PostgREST exact count lives in the Content-Range header.
        Mock::given(method("GET"))
            .and(wm_path("/rest/v1/messages"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-range", "0-0/7")
                    .set_body_string("[]"),
            )
            .expect(2)
            .mount(&server)
            .await;

        let sb = SupabaseHealthClient::new(server.uri(), "test-key".to_string());
        let ctx = make_ctx(Some(sb), true);
        let cache = tokio::sync::Mutex::new(None);
        let body = render_health(&ctx, &cache).await;
        let v = parse_json(&body);
        assert_eq!(v["outbound_queue_depth"], 7);
        assert_eq!(v["dead_lettered_count"], 7);
    }

    #[tokio::test]
    async fn health_is_cached_for_2s() {
        use wiremock::matchers::{method, path as wm_path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        // Each /health call issues TWO GETs (queue depth + dead-letter)
        // against Supabase, so two /health calls uncached = 4 GETs.
        // A cache hit serves from memory → only 2 GETs for the first
        // call. After the TTL expires, 2 more GETs for the second call.
        Mock::given(method("GET"))
            .and(wm_path("/rest/v1/messages"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-range", "0-0/1")
                    .set_body_string("[]"),
            )
            .expect(4)
            .mount(&server)
            .await;

        let sb = SupabaseHealthClient::new(server.uri(), "test-key".to_string());
        let ctx = make_ctx(Some(sb), true);
        let cache = tokio::sync::Mutex::new(None);

        // First call — hits the network (2 GETs).
        let _ = render_health(&ctx, &cache).await;
        // Second call within the TTL — must be served from cache (0 GETs).
        let _ = render_health(&ctx, &cache).await;
        // Force the cache entry to be old enough to expire.
        {
            let mut guard = cache.lock().await;
            if let Some(ref mut entry) = *guard {
                entry.computed_at = Instant::now() - StdDuration::from_secs(5);
            }
        }
        // Third call — cache expired, another 2 GETs.
        let _ = render_health(&ctx, &cache).await;
    }

    #[tokio::test]
    async fn health_records_uptime_and_webhook_reachability() {
        let ctx = make_ctx(None, false);
        ctx.observed.record_webhook("a", true);
        // Small sleep so uptime_s > 0 deterministically
        tokio::time::sleep(StdDuration::from_millis(50)).await;
        let cache = tokio::sync::Mutex::new(None);
        let body = render_health(&ctx, &cache).await;
        let v = parse_json(&body);
        assert_eq!(v["webhook_reachable"], serde_json::Value::Bool(true));
        assert!(v["uptime_s"].as_u64().is_some());
    }

    // -----------------------------------------------------------------
    // /react and /typing handlers
    // -----------------------------------------------------------------

    async fn bb_mock_reachable() -> (wiremock::MockServer, BlueBubblesClient) {
        let server = wiremock::MockServer::start().await;
        let client = BlueBubblesClient::new_for_test(server.uri(), "pw");
        (server, client)
    }

    fn parse_body(s: &str) -> serde_json::Value {
        serde_json::from_str(s).expect("handler body must be JSON")
    }

    #[tokio::test]
    async fn react_returns_503_when_bb_unconfigured() {
        let body = r#"{"phone":"+1","target_message_id":"m","reaction":"loved"}"#;
        let (status, resp) = handle_react(body, None).await.unwrap();
        assert_eq!(status, 503);
        let v = parse_body(&resp);
        assert_eq!(v["error"], "bluebubbles not configured");
    }

    #[tokio::test]
    async fn typing_returns_503_when_bb_unconfigured() {
        let body = r#"{"phone":"+1","active":true}"#;
        let (status, resp) = handle_typing(body, None).await.unwrap();
        assert_eq!(status, 503);
        let v = parse_body(&resp);
        assert_eq!(v["error"], "bluebubbles not configured");
    }

    #[tokio::test]
    async fn react_derives_1to1_chat_guid_from_phone() {
        use wiremock::matchers::{body_json, method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let (server, client) = bb_mock_reachable().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/message/react"))
            .and(body_json(serde_json::json!({
                "chatGuid": "iMessage;-;+15551234567",
                "selectedMessageGuid": "msg-123",
                "reaction": "love"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"data":{"guid":"t"}}"#))
            .expect(1)
            .mount(&server)
            .await;

        let body =
            r#"{"phone":"+15551234567","target_message_id":"msg-123","reaction":"loved"}"#;
        let (status, resp) = handle_react(body, Some(&client)).await.unwrap();
        assert_eq!(status, 200, "unexpected status: body={resp}");
        let v = parse_body(&resp);
        assert_eq!(v["success"], true);
    }

    #[tokio::test]
    async fn react_uses_explicit_chat_guid_when_provided() {
        use wiremock::matchers::{body_json, method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let (server, client) = bb_mock_reachable().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/message/react"))
            .and(body_json(serde_json::json!({
                "chatGuid": "iMessage;+;chat-xyz",
                "selectedMessageGuid": "m",
                "reaction": "like"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"data":{"guid":"t"}}"#))
            .expect(1)
            .mount(&server)
            .await;

        let body = r#"{"chat_guid":"iMessage;+;chat-xyz","target_message_id":"m","reaction":"liked"}"#;
        let (status, _) = handle_react(body, Some(&client)).await.unwrap();
        assert_eq!(status, 200);
    }

    #[tokio::test]
    async fn react_remove_flag_uses_minus_prefix() {
        use wiremock::matchers::{body_json, method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let (server, client) = bb_mock_reachable().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/message/react"))
            .and(body_json(serde_json::json!({
                "chatGuid": "iMessage;-;+1",
                "selectedMessageGuid": "m",
                "reaction": "-love"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"data":{"guid":"t"}}"#))
            .expect(1)
            .mount(&server)
            .await;

        let body = r#"{"phone":"+1","target_message_id":"m","reaction":"loved","remove":true}"#;
        let (status, _) = handle_react(body, Some(&client)).await.unwrap();
        assert_eq!(status, 200);
    }

    #[tokio::test]
    async fn react_rejects_unknown_reaction_label_with_400() {
        let (server, client) = bb_mock_reachable().await;
        // BB server must not be called for a bad label — Bridge guards locally.
        use wiremock::matchers::method as wm_method;
        use wiremock::{Mock, ResponseTemplate};
        Mock::given(wm_method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;

        let body = r#"{"phone":"+1","target_message_id":"m","reaction":"thumbsup"}"#;
        let (status, resp) = handle_react(body, Some(&client)).await.unwrap();
        assert_eq!(status, 400);
        let v = parse_body(&resp);
        assert_eq!(v["error"], "unknown reaction: thumbsup");
        assert!(v["valid"].is_array());
        assert!(v["valid"]
            .as_array()
            .unwrap()
            .iter()
            .any(|x| x == "loved"));
    }

    #[tokio::test]
    async fn react_requires_chat_guid_or_phone() {
        let (_, client) = bb_mock_reachable().await;
        let body = r#"{"target_message_id":"m","reaction":"loved"}"#;
        let (status, resp) = handle_react(body, Some(&client)).await.unwrap();
        assert_eq!(status, 400);
        let v = parse_body(&resp);
        assert_eq!(v["error"], "chat_guid or phone is required");
    }

    #[tokio::test]
    async fn react_requires_target_message_id() {
        let (_, client) = bb_mock_reachable().await;
        let body = r#"{"phone":"+1","target_message_id":"","reaction":"loved"}"#;
        let (status, resp) = handle_react(body, Some(&client)).await.unwrap();
        assert_eq!(status, 400);
        let v = parse_body(&resp);
        assert_eq!(v["error"], "target_message_id is required");
    }

    #[tokio::test]
    async fn react_invalid_json_is_400() {
        let (_, client) = bb_mock_reachable().await;
        let (status, _) = handle_react("not json", Some(&client)).await.unwrap();
        assert_eq!(status, 400);
    }

    #[tokio::test]
    async fn react_upstream_bb_error_maps_to_502() {
        use wiremock::matchers::{method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let (server, client) = bb_mock_reachable().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/message/react"))
            .respond_with(
                ResponseTemplate::new(400).set_body_string(r#"{"error":"private api unavailable"}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let body = r#"{"phone":"+1","target_message_id":"m","reaction":"loved"}"#;
        let (status, _) = handle_react(body, Some(&client)).await.unwrap();
        assert_eq!(status, 502);
    }

    #[tokio::test]
    async fn typing_true_posts_and_false_deletes() {
        use wiremock::matchers::{method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let (server, client) = bb_mock_reachable().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/chat/iMessage;-;+1/typing"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"message":"ok"}"#))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(wm_method("DELETE"))
            .and(wm_path("/api/v1/chat/iMessage;-;+1/typing"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"message":"ok"}"#))
            .expect(1)
            .mount(&server)
            .await;

        let (s1, _) = handle_typing(r#"{"phone":"+1","active":true}"#, Some(&client))
            .await
            .unwrap();
        assert_eq!(s1, 200);
        let (s2, _) = handle_typing(r#"{"phone":"+1","active":false}"#, Some(&client))
            .await
            .unwrap();
        assert_eq!(s2, 200);
    }

    #[tokio::test]
    async fn typing_requires_chat_guid_or_phone() {
        let (_, client) = bb_mock_reachable().await;
        let body = r#"{"active":true}"#;
        let (status, resp) = handle_typing(body, Some(&client)).await.unwrap();
        assert_eq!(status, 400);
        let v = parse_body(&resp);
        assert_eq!(v["error"], "chat_guid or phone is required");
    }

    #[tokio::test]
    async fn typing_invalid_json_is_400() {
        let (_, client) = bb_mock_reachable().await;
        let (status, _) = handle_typing("{", Some(&client)).await.unwrap();
        assert_eq!(status, 400);
    }

    // -----------------------------------------------------------------
    // /send with attachments — Task G
    // -----------------------------------------------------------------

    /// Minimal BB mock that accepts any attachment POST. Returns the
    /// `MockServer` so callers can inspect captured requests and assert
    /// hit counts.
    async fn bb_attachment_mock() -> (wiremock::MockServer, BlueBubblesClient) {
        use wiremock::matchers::{method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let server = wiremock::MockServer::start().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/message/attachment"))
            .respond_with(
                ResponseTemplate::new(200).set_body_string(r#"{"data":{"guid":"att"}}"#),
            )
            .mount(&server)
            .await;
        let client = BlueBubblesClient::new_for_test(server.uri(), "pw");
        (server, client)
    }

    /// Find a multipart field in a captured request body.
    fn mp_text(body: &[u8], name: &str) -> Option<String> {
        let needle = format!("name=\"{}\"", name);
        let s = String::from_utf8_lossy(body);
        let idx = s.find(&needle)?;
        let after = &s[idx..];
        let start = after.find("\r\n\r\n")? + 4;
        let rest = &after[start..];
        let end = rest.find("\r\n")?;
        Some(rest[..end].to_string())
    }

    fn mp_file(body: &[u8]) -> Option<Vec<u8>> {
        let marker = b"name=\"attachment\"";
        let pos = body.windows(marker.len()).position(|w| w == marker)?;
        let after = &body[pos..];
        let header_end = after
            .windows(4)
            .position(|w| w == b"\r\n\r\n")?
            + 4;
        let file_start = pos + header_end;
        let tail = &body[file_start..];
        let file_end = tail
            .windows(4)
            .position(|w| w == b"\r\n--")?;
        Some(body[file_start..file_start + file_end].to_vec())
    }

    /// A non-existent chat.db path. The attachment handler's
    /// verify-via-chat.db fallback is only reached on timeout; the happy
    /// paths tolerate a missing DB (ROWID capture falls back to 0).
    fn no_chatdb() -> PathBuf {
        PathBuf::from("/nonexistent/chat.db")
    }

    #[tokio::test]
    async fn send_without_attachment_or_text_is_400() {
        // No AppleScript path should fire (phone OR text/attachment
        // missing) and we don't hit BB regardless.
        let body = r#"{"phone":"+1"}"#;
        let (status, resp) = handle_send(body, &no_chatdb(), None).await.unwrap();
        assert_eq!(status, 400);
        let v = parse_body(&resp);
        assert_eq!(v["error"], "text or attachment is required");
    }

    #[tokio::test]
    async fn send_attachment_without_bluebubbles_returns_503() {
        let body = r#"{
            "phone":"+15551234567",
            "attachment":{"source":"base64","data":"aGk=","filename":"x.txt"}
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), None).await.unwrap();
        assert_eq!(status, 503);
        let v = parse_body(&resp);
        assert_eq!(
            v["error"],
            "bluebubbles not configured — attachments unavailable"
        );
    }

    #[tokio::test]
    async fn send_attachment_base64_success_hits_bb_with_correct_fields() {
        let (server, client) = bb_attachment_mock().await;

        // "hello\n" → aGVsbG8K
        let body = r#"{
            "phone":"+15551234567",
            "attachment":{
                "source":"base64",
                "data":"aGVsbG8K",
                "filename":"note.txt",
                "mime_type":"text/plain"
            }
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 200, "unexpected body: {resp}");

        let received = &server.received_requests().await.unwrap();
        assert_eq!(received.len(), 1);
        let req = &received[0];
        assert_eq!(req.url.path(), "/api/v1/message/attachment");
        assert_eq!(
            mp_text(&req.body, "chatGuid").as_deref(),
            Some("iMessage;-;+15551234567"),
        );
        assert_eq!(mp_text(&req.body, "name").as_deref(), Some("note.txt"));
        assert_eq!(mp_file(&req.body).as_deref(), Some(&b"hello\n"[..]));
    }

    #[tokio::test]
    async fn send_attachment_path_success_hits_bb() {
        use tempfile::NamedTempFile;
        let (server, client) = bb_attachment_mock().await;

        let payload = b"local-file-bytes";
        let tmp = NamedTempFile::new().expect("tempfile");
        std::fs::write(tmp.path(), payload).unwrap();
        let path_str = tmp.path().to_str().unwrap().to_string();

        let body = format!(
            r#"{{"phone":"+1","attachment":{{"source":"path","path":"{}","mime_type":"application/octet-stream"}}}}"#,
            path_str.replace('\\', "\\\\"),
        );
        let (status, _) = handle_send(&body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 200);

        let received = &server.received_requests().await.unwrap();
        assert_eq!(received.len(), 1);
        assert_eq!(mp_file(&received[0].body).as_deref(), Some(&payload[..]));
    }

    #[tokio::test]
    async fn send_attachment_url_success_end_to_end_gif() {
        use wiremock::matchers::{method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};

        // Upstream source — returns a tiny valid GIF.
        let source = wiremock::MockServer::start().await;
        let gif_bytes: Vec<u8> = vec![
            0x47, 0x49, 0x46, 0x38, 0x39, 0x61, // "GIF89a"
            0x01, 0x00, 0x01, 0x00, 0x00, 0xff, 0x00, 0x2c,
            0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0x02,
            0x01, 0x44, 0x00, 0x3b,
        ];
        Mock::given(wm_method("GET"))
            .and(wm_path("/foo.gif"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "image/gif")
                    .set_body_bytes(gif_bytes.clone()),
            )
            .expect(1)
            .mount(&source)
            .await;

        // BB destination — expects the exact GIF bytes, sniffed as image/gif.
        let (bb_server, client) = bb_attachment_mock().await;

        let url = format!("{}/foo.gif", source.uri());
        let body = format!(
            r#"{{"phone":"+15551234567","attachment":{{"source":"url","url":"{}"}}}}"#,
            url
        );
        let (status, resp) = handle_send(&body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 200, "body: {resp}");

        let received = &bb_server.received_requests().await.unwrap();
        assert_eq!(received.len(), 1, "BB should see exactly one attachment");
        let req = &received[0];
        assert_eq!(mp_file(&req.body).as_deref(), Some(gif_bytes.as_slice()));
        // Filename inferred from URL path.
        assert_eq!(mp_text(&req.body, "name").as_deref(), Some("foo.gif"));
        // MIME sniffed from bytes → image/gif (not explicitly passed).
        let ct_header = req
            .body
            .windows(b"Content-Type: image/gif".len())
            .any(|w| w == b"Content-Type: image/gif");
        assert!(ct_header, "multipart Content-Type should be image/gif");
    }

    #[tokio::test]
    async fn send_attachment_oversized_returns_413_without_hitting_bb() {
        use wiremock::matchers::method as wm_method;
        use wiremock::{Mock, ResponseTemplate};
        let server = wiremock::MockServer::start().await;
        // No BB calls should happen when the cap is tripped.
        Mock::given(wm_method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        // Tiny-cap client — 32-byte ceiling lets us exercise the 413
        // path with a few bytes of base64 instead of allocating 100 MB.
        let client = BlueBubblesClient::new_for_test_with_cap(server.uri(), "pw", 32);

        // 64 base64 chars → 48 decoded bytes, over the 32-byte cap.
        let big = "A".repeat(64);
        let body = format!(
            r#"{{"phone":"+1","attachment":{{"source":"base64","data":"{}","filename":"x.bin"}}}}"#,
            big
        );
        let (status, resp) = handle_send(&body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 413, "body: {resp}");
        let v = parse_body(&resp);
        assert!(
            v["error"]
                .as_str()
                .unwrap_or("")
                .contains("max_attachment_bytes"),
            "error should mention cap: {}", v["error"],
        );
    }

    #[tokio::test]
    async fn send_attachment_path_nonexistent_returns_400() {
        let (server, client) = bb_attachment_mock().await;
        use wiremock::matchers::method as wm_method;
        use wiremock::{Mock, ResponseTemplate};
        Mock::given(wm_method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;

        let body = r#"{
            "phone":"+1",
            "attachment":{"source":"path","path":"/tmp/definitely-not-a-real-path-xyzzy-1234"}
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 400, "body: {resp}");
        let v = parse_body(&resp);
        assert!(v["error"].as_str().unwrap_or("").contains("attachment.path"));
    }

    #[tokio::test]
    async fn send_attachment_unknown_source_returns_400() {
        let (_, client) = bb_attachment_mock().await;
        let body = r#"{
            "phone":"+1",
            "attachment":{"source":"ftp","url":"ftp://x/y"}
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 400);
        let v = parse_body(&resp);
        assert!(
            v["error"]
                .as_str()
                .unwrap_or("")
                .contains("source must be one of"),
            "{}", v["error"],
        );
    }

    #[tokio::test]
    async fn send_attachment_base64_invalid_returns_400() {
        let (_, client) = bb_attachment_mock().await;
        let body = r#"{
            "phone":"+1",
            "attachment":{"source":"base64","data":"!!not-valid-base64!!","filename":"x.bin"}
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 400);
        let v = parse_body(&resp);
        assert!(v["error"].as_str().unwrap_or("").contains("base64"));
    }

    // -----------------------------------------------------------------
    // BB v1.9.9 attachment HTTP-hang workaround — verify-via-chat.db
    // -----------------------------------------------------------------

    /// Build a chat.db at a temp path with the chat and one pre-existing
    /// outbound row. `rowid_before` captured by `handle_send` will be 100.
    fn build_verify_chatdb(chat_guid: &str) -> (tempfile::NamedTempFile, PathBuf) {
        use crate::watcher::test_support::*;
        use rusqlite::Connection;
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_path_buf();
        let conn = Connection::open(&path).unwrap();
        create_chatdb_schema(&conn);
        insert_handle(&conn, 1, "+15551234567");
        insert_chat(&conn, 1, chat_guid, "+15551234567");
        insert_message(&conn, 100, "pre-existing", Some(""), 1, 1, 1, "iMessage");
        join_chat_message(&conn, 1, 100);
        drop(conn);
        (tmp, path)
    }

    /// Insert the "post-send" outbound attachment row Messages.app would
    /// write after BB's dispatch — but don't do it until `after`, to
    /// simulate the chat.db row landing while Bridge is waiting on the
    /// hung HTTP response.
    fn schedule_post_send_row(db_path: PathBuf, after: Duration) {
        tokio::spawn(async move {
            tokio::time::sleep(after).await;
            use crate::watcher::test_support::*;
            use rusqlite::Connection;
            let conn = Connection::open(&db_path).unwrap();
            insert_message(&conn, 200, "post-send", Some(""), 2, 1, 1, "iMessage");
            join_chat_message(&conn, 1, 200);
            insert_attachment_for_message(&conn, 900, 200, "hello.gif", "image/gif");
        });
    }

    #[tokio::test]
    async fn send_attachment_normal_success_no_verified_via_field() {
        // Sanity: when BB responds in <1s, no chat.db lookup happens
        // and the response is the usual shape (no verified_via field).
        let (_server, client) = bb_attachment_mock().await;
        let body = r#"{
            "phone":"+15551234567",
            "attachment":{"source":"base64","data":"aGk=","filename":"x.txt","mime_type":"text/plain"}
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 200, "body: {resp}");
        let v = parse_body(&resp);
        assert_eq!(v["success"], true);
        assert!(v.get("verified_via").is_none(), "no fallback should fire");
    }

    #[tokio::test]
    async fn send_attachment_bb_hangs_verified_via_chatdb_returns_200() {
        use wiremock::matchers::{method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        // BB holds the connection open past the client's attachment
        // timeout — mirrors v1.9.9's real behavior.
        let server = wiremock::MockServer::start().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/message/attachment"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_secs(10))
                    .set_body_string(r#"{"data":{"guid":"never-arrives"}}"#),
            )
            .mount(&server)
            .await;
        let client = BlueBubblesClient::new_for_test_with_attachment_timeout(
            server.uri(),
            "pw",
            Duration::from_millis(250),
        );
        let (_tmp, db_path) = build_verify_chatdb("iMessage;-;+15551234567");
        // Simulate Messages.app writing the post-send row while Bridge
        // is waiting on the hung HTTP response. Lands during the 1s
        // chat-db verify grace period.
        schedule_post_send_row(db_path.clone(), Duration::from_millis(500));

        let body = r#"{
            "phone":"+15551234567",
            "attachment":{"source":"base64","data":"aGk=","filename":"x.txt","mime_type":"text/plain"}
        }"#;
        let (status, resp) = handle_send(body, &db_path, Some(&client)).await.unwrap();
        assert_eq!(status, 200, "body: {resp}");
        let v = parse_body(&resp);
        assert_eq!(v["success"], true);
        assert_eq!(
            v["verified_via"], "chat_db",
            "must signal fallback verification"
        );
    }

    #[tokio::test]
    async fn send_attachment_bb_hangs_no_chatdb_match_returns_502() {
        use wiremock::matchers::{method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let server = wiremock::MockServer::start().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/message/attachment"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_secs(10))
                    .set_body_string(r#"{"data":{"guid":"never-arrives"}}"#),
            )
            .mount(&server)
            .await;
        let client = BlueBubblesClient::new_for_test_with_attachment_timeout(
            server.uri(),
            "pw",
            Duration::from_millis(250),
        );
        // No post-send row ever lands → verification will fail.
        let (_tmp, db_path) = build_verify_chatdb("iMessage;-;+15551234567");

        let body = r#"{
            "phone":"+15551234567",
            "attachment":{"source":"base64","data":"aGk=","filename":"x.txt","mime_type":"text/plain"}
        }"#;
        let (status, resp) = handle_send(body, &db_path, Some(&client)).await.unwrap();
        assert_eq!(status, 502);
        let v = parse_body(&resp);
        let err = v["error"].as_str().unwrap_or("");
        assert!(
            err.contains("chat.db shows no outbound message"),
            "clearer error expected, got: {err}"
        );
    }

    // -----------------------------------------------------------------
    // /mark-read — Task H
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn mark_read_returns_503_when_bb_unconfigured() {
        let body = r#"{"phone":"+15551234567"}"#;
        let (status, resp) = handle_mark_read(body, None).await.unwrap();
        assert_eq!(status, 503);
        let v = parse_body(&resp);
        assert_eq!(v["error"], "bluebubbles not configured");
    }

    #[tokio::test]
    async fn mark_read_resolves_phone_to_chat_guid() {
        use wiremock::matchers::{method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let (server, client) = bb_mock_reachable().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/chat/iMessage;-;+15551234567/read"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"message":"ok"}"#))
            .expect(1)
            .mount(&server)
            .await;

        let body = r#"{"phone":"+15551234567"}"#;
        let (status, resp) = handle_mark_read(body, Some(&client)).await.unwrap();
        assert_eq!(status, 200, "body: {resp}");
        let v = parse_body(&resp);
        assert_eq!(v["success"], true);
    }

    #[tokio::test]
    async fn mark_read_accepts_explicit_chat_guid() {
        use wiremock::matchers::{method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let (server, client) = bb_mock_reachable().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/chat/iMessage;+;chat-xyz/read"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"message":"ok"}"#))
            .expect(1)
            .mount(&server)
            .await;

        let body = r#"{"chat_guid":"iMessage;+;chat-xyz"}"#;
        let (status, _) = handle_mark_read(body, Some(&client)).await.unwrap();
        assert_eq!(status, 200);
    }

    #[tokio::test]
    async fn mark_read_returns_502_on_bb_5xx() {
        use wiremock::matchers::{method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let (server, client) = bb_mock_reachable().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/chat/iMessage;-;+1/read"))
            .respond_with(
                ResponseTemplate::new(500).set_body_string(r#"{"error":"private api unavailable"}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let body = r#"{"phone":"+1"}"#;
        let (status, _) = handle_mark_read(body, Some(&client)).await.unwrap();
        assert_eq!(status, 502);
    }

    #[tokio::test]
    async fn mark_read_requires_phone_or_chat_guid() {
        let (_, client) = bb_mock_reachable().await;
        let body = r#"{}"#;
        let (status, resp) = handle_mark_read(body, Some(&client)).await.unwrap();
        assert_eq!(status, 400);
        let v = parse_body(&resp);
        assert_eq!(v["error"], "chat_guid or phone is required");
    }

    // -----------------------------------------------------------------
    // /send with reply_to_message_id and effect — Task H
    // -----------------------------------------------------------------

    /// BB mock that accepts any POST /api/v1/message/text. Returns the
    /// server for call-count assertions.
    async fn bb_text_mock() -> (wiremock::MockServer, BlueBubblesClient) {
        use wiremock::matchers::{method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let server = wiremock::MockServer::start().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/message/text"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"data":{"guid":"m"}}"#))
            .mount(&server)
            .await;
        let client = BlueBubblesClient::new_for_test(server.uri(), "pw");
        (server, client)
    }

    #[tokio::test]
    async fn send_with_reply_to_posts_selected_message_guid_to_bb() {
        let (server, client) = bb_text_mock().await;
        let body = r#"{
            "phone":"+15551234567",
            "text":"yeah agreed",
            "reply_to_message_id":"orig-123"
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 200, "body: {resp}");

        let received = server.received_requests().await.unwrap();
        assert_eq!(received.len(), 1, "BB should see exactly one text call");
        let v: serde_json::Value = serde_json::from_slice(&received[0].body).unwrap();
        assert_eq!(v["chatGuid"], "iMessage;-;+15551234567");
        assert_eq!(v["message"], "yeah agreed");
        assert_eq!(v["method"], "private-api");
        assert_eq!(v["selectedMessageGuid"], "orig-123");
        assert_eq!(v["partIndex"], 0);
    }

    #[tokio::test]
    async fn send_with_reply_to_custom_part_index_is_forwarded() {
        let (server, client) = bb_text_mock().await;
        let body = r#"{
            "phone":"+1",
            "text":"hi",
            "reply_to_message_id":"orig-123",
            "reply_to_part_index":5
        }"#;
        let (status, _) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 200);
        let received = server.received_requests().await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&received[0].body).unwrap();
        assert_eq!(v["partIndex"], 5);
    }

    #[tokio::test]
    async fn send_with_reply_to_returns_503_when_bb_unconfigured() {
        let body = r#"{
            "phone":"+15551234567",
            "text":"yeah agreed",
            "reply_to_message_id":"orig-123"
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), None).await.unwrap();
        assert_eq!(status, 503);
        let v = parse_body(&resp);
        assert!(
            v["error"]
                .as_str()
                .unwrap_or("")
                .contains("inline replies unavailable"),
            "error: {}",
            v["error"]
        );
    }

    #[tokio::test]
    async fn send_without_reply_to_uses_applescript_path_zero_bb_hits() {
        use wiremock::matchers::method as wm_method;
        use wiremock::{Mock, ResponseTemplate};
        // Build a BB mock that records zero POSTs — the no-reply/no-effect
        // path must NOT touch BB regardless of whether it's configured.
        let server = wiremock::MockServer::start().await;
        Mock::given(wm_method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let client = BlueBubblesClient::new_for_test(server.uri(), "pw");

        // AppleScript send will fail (osascript not actually driving
        // Messages here); the handler returns 500 for that. The test
        // cares about BB-hit-count, not send success, so we just verify
        // the `expect(0)` mock was honored by dropping the server.
        let body = r#"{"phone":"+15551234567","text":"no reply here"}"#;
        let _ = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        // Drop triggers wiremock's end-of-life `expect` verification.
        drop(server);
    }

    #[tokio::test]
    async fn send_with_effect_posts_effect_id_to_bb() {
        let (server, client) = bb_text_mock().await;
        let body = r#"{
            "phone":"+15551234567",
            "text":"happy birthday!!",
            "effect":"fireworks"
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 200, "body: {resp}");

        let received = server.received_requests().await.unwrap();
        assert_eq!(received.len(), 1);
        let v: serde_json::Value = serde_json::from_slice(&received[0].body).unwrap();
        assert_eq!(
            v["effectId"],
            "com.apple.messages.effect.CKFireworksEffect"
        );
        assert!(
            v.get("selectedMessageGuid").is_none(),
            "no reply → no selectedMessageGuid"
        );
    }

    #[tokio::test]
    async fn send_with_unknown_effect_returns_400_with_valid_list() {
        let (_server, client) = bb_text_mock().await;
        let body = r#"{
            "phone":"+1",
            "text":"hi",
            "effect":"bogus"
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 400, "body: {resp}");
        let v = parse_body(&resp);
        assert_eq!(v["error"], "unknown effect: bogus");
        let valid = v["valid"].as_array().expect("valid should be array");
        assert!(valid.iter().any(|x| x == "fireworks"));
        assert!(valid.iter().any(|x| x == "invisible_ink"));
    }

    #[tokio::test]
    async fn send_with_effect_returns_503_when_bb_unconfigured() {
        let body = r#"{
            "phone":"+1",
            "text":"hi",
            "effect":"fireworks"
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), None).await.unwrap();
        assert_eq!(status, 503);
        let v = parse_body(&resp);
        assert!(
            v["error"]
                .as_str()
                .unwrap_or("")
                .contains("send effects unavailable"),
            "error: {}",
            v["error"]
        );
    }

    #[tokio::test]
    async fn send_with_reply_to_and_effect_posts_both_fields_on_one_bb_call() {
        let (server, client) = bb_text_mock().await;
        let body = r#"{
            "phone":"+1",
            "text":"yes!!",
            "reply_to_message_id":"orig-123",
            "reply_to_part_index":2,
            "effect":"confetti"
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 200, "body: {resp}");

        let received = server.received_requests().await.unwrap();
        assert_eq!(
            received.len(),
            1,
            "reply+effect must land in a single BB call"
        );
        let v: serde_json::Value = serde_json::from_slice(&received[0].body).unwrap();
        assert_eq!(v["selectedMessageGuid"], "orig-123");
        assert_eq!(v["partIndex"], 2);
        assert_eq!(
            v["effectId"],
            "com.apple.messages.effect.CKConfettiEffect"
        );
    }

    #[tokio::test]
    async fn send_with_attachment_and_reply_to_returns_400() {
        // Conflict path — no BB call should fire.
        use wiremock::matchers::method as wm_method;
        use wiremock::{Mock, ResponseTemplate};
        let server = wiremock::MockServer::start().await;
        Mock::given(wm_method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let client = BlueBubblesClient::new_for_test(server.uri(), "pw");

        let body = r#"{
            "phone":"+1",
            "text":"hi",
            "attachment":{"source":"base64","data":"aGk=","filename":"x.txt"},
            "reply_to_message_id":"orig-123"
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 400, "body: {resp}");
        let v = parse_body(&resp);
        assert!(
            v["error"]
                .as_str()
                .unwrap_or("")
                .contains("attachment cannot be combined"),
            "error: {}",
            v["error"]
        );
    }

    #[tokio::test]
    async fn send_with_attachment_and_effect_returns_400() {
        use wiremock::matchers::method as wm_method;
        use wiremock::{Mock, ResponseTemplate};
        let server = wiremock::MockServer::start().await;
        Mock::given(wm_method("POST"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let client = BlueBubblesClient::new_for_test(server.uri(), "pw");

        let body = r#"{
            "phone":"+1",
            "text":"hi",
            "attachment":{"source":"base64","data":"aGk=","filename":"x.txt"},
            "effect":"fireworks"
        }"#;
        let (status, _) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 400);
    }

    #[tokio::test]
    async fn send_with_reply_to_missing_text_returns_400() {
        // Reply/effect paths require text (BB's /message/text won't accept
        // empty message on private-api without a subject).
        let (_server, client) = bb_text_mock().await;
        let body = r#"{
            "phone":"+1",
            "reply_to_message_id":"orig-123"
        }"#;
        let (status, resp) = handle_send(body, &no_chatdb(), Some(&client)).await.unwrap();
        assert_eq!(status, 400, "body: {resp}");
        let v = parse_body(&resp);
        assert!(
            v["error"]
                .as_str()
                .unwrap_or("")
                .contains("text is required"),
            "error: {}",
            v["error"]
        );
    }

    #[tokio::test]
    async fn send_with_reply_bb_hang_verified_via_chatdb_returns_200() {
        use wiremock::matchers::{method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let server = wiremock::MockServer::start().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/message/text"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_secs(10))
                    .set_body_string(r#"{"data":{"guid":"never"}}"#),
            )
            .mount(&server)
            .await;
        let client = BlueBubblesClient::new_for_test_with_text_timeout(
            server.uri(),
            "pw",
            Duration::from_millis(250),
        );
        let (_tmp, db_path) = build_verify_chatdb("iMessage;-;+15551234567");
        // Simulate Messages.app writing a new outbound text row while
        // Bridge is stuck on the hung HTTP response — no attachment on
        // the row, since this is the /message/text path.
        let dbp = db_path.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            use crate::watcher::test_support::*;
            use rusqlite::Connection;
            let conn = Connection::open(&dbp).unwrap();
            insert_message(&conn, 201, "post-reply", Some("yeah agreed"), 2, 1, 1, "iMessage");
            join_chat_message(&conn, 1, 201);
        });

        let body = r#"{
            "phone":"+15551234567",
            "text":"yeah agreed",
            "reply_to_message_id":"orig-123"
        }"#;
        let (status, resp) = handle_send(body, &db_path, Some(&client)).await.unwrap();
        assert_eq!(status, 200, "body: {resp}");
        let v = parse_body(&resp);
        assert_eq!(v["success"], true);
        assert_eq!(
            v["verified_via"], "chat_db",
            "hung-response path must signal fallback"
        );
    }

    #[tokio::test]
    async fn send_with_effect_bb_hang_no_chatdb_match_returns_502() {
        use wiremock::matchers::{method as wm_method, path as wm_path};
        use wiremock::{Mock, ResponseTemplate};
        let server = wiremock::MockServer::start().await;
        Mock::given(wm_method("POST"))
            .and(wm_path("/api/v1/message/text"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_secs(10))
                    .set_body_string(r#"{"data":{"guid":"never"}}"#),
            )
            .mount(&server)
            .await;
        let client = BlueBubblesClient::new_for_test_with_text_timeout(
            server.uri(),
            "pw",
            Duration::from_millis(250),
        );
        // chat.db has a pre-existing row at ROWID 100 but NO new row
        // lands during the grace period.
        let (_tmp, db_path) = build_verify_chatdb("iMessage;-;+15551234567");

        let body = r#"{
            "phone":"+15551234567",
            "text":"hi",
            "effect":"fireworks"
        }"#;
        let (status, resp) = handle_send(body, &db_path, Some(&client)).await.unwrap();
        assert_eq!(status, 502);
        let v = parse_body(&resp);
        let err = v["error"].as_str().unwrap_or("");
        assert!(
            err.contains("chat.db shows no outbound message"),
            "clearer error expected, got: {err}"
        );
    }
}
