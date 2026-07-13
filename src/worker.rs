//! Durable outbound queue worker (PRD M4 Bridge half).
//!
//! Polls Supabase `messages` rows with `direction = 'outbound'` that have not
//! been delivered or dead-lettered. Claims each row atomically, rate-limits
//! per recipient, sends via AppleScript, and updates the row with either
//! `channel_delivered='bridge' + delivered_at` or `error_reason`. Rows that
//! fail five times are dead-lettered.
//!
//! Retry backoff between attempts on the same row: 2s, 5s, 15s, 60s, 300s.
//!
//! Depends on the consumer app's `messages` table exposing the outbound-queue
//! columns: `idempotency_key`, `channel_attempted`, `channel_delivered`,
//! `attempt_count`, `attempted_at`, `delivered_at`, `error_reason`,
//! `dead_lettered_at`. See README "Integration contract" for the full schema.

use crate::bluebubbles::BlueBubblesClient;
use crate::degraded::{DegradedState, SUPABASE_AUTH_REJECTED, SUPABASE_SCHEMA_INCOMPATIBLE};
use crate::observability::ObservedState;
use crate::sender;
use crate::shutdown::ShutdownToken;
use reqwest::Client;
use serde::Deserialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tracing::{debug, error, info, warn};

/// Backoff (seconds) applied between successive attempts on the same row.
/// Indexed by `attempt_count` of the *previous* attempt: a row with
/// `attempt_count=1` must wait BACKOFF_SCHEDULE_SECS[0]=2s before retrying.
pub const BACKOFF_SCHEDULE_SECS: [u64; 5] = [2, 5, 15, 60, 300];

/// After this many failed attempts the row is dead-lettered.
pub const MAX_ATTEMPTS: i32 = 5;

/// Rate-limit capacity (burst) per recipient phone.
pub const BUCKET_CAPACITY: f64 = 3.0;

/// Rate-limit refill (tokens/sec) per recipient phone.
pub const BUCKET_REFILL_PER_SEC: f64 = 1.0;

/// How often to re-run the schema probe after a conclusive result. Transient
/// probe failures re-probe on the next tick (no cooldown).
pub const SCHEMA_PROBE_INTERVAL: Duration = Duration::from_secs(300);

/// Result of a single schema probe against Supabase.
#[derive(Debug)]
enum ProbeOutcome {
    /// Probe succeeded — schema has the outbound-queue columns.
    Ok,
    /// 400 with a "column ... does not exist" body. The consumer app hasn't
    /// shipped the outbound-queue columns yet.
    SchemaIncompatible { body: String },
    /// 401/403 — the service-role key was rejected.
    AuthRejected { status: u16 },
    /// Network error, 5xx, or any other non-conclusive response. Don't touch
    /// the degraded state; re-probe next tick.
    Transient { reason: String },
}

/// Returns the wait duration after an attempt with `attempt_count` already
/// recorded. `attempt_count` is the total number of attempts so far.
pub fn backoff_for(attempt_count: i32) -> Duration {
    let idx = (attempt_count - 1).max(0) as usize;
    let idx = idx.min(BACKOFF_SCHEDULE_SECS.len() - 1);
    Duration::from_secs(BACKOFF_SCHEDULE_SECS[idx])
}

/// Is this row eligible to be retried right now?
pub fn is_ready_to_retry(attempt_count: i32, attempted_at: Option<&str>, now: chrono::DateTime<chrono::Utc>) -> bool {
    if attempt_count <= 0 {
        return true;
    }
    let last = match attempted_at.and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok()) {
        Some(t) => t.with_timezone(&chrono::Utc),
        None => return true,
    };
    let wait = backoff_for(attempt_count);
    let ready_at = last + chrono::Duration::from_std(wait).unwrap_or(chrono::Duration::seconds(0));
    now >= ready_at
}

/// Token bucket limiter — per-recipient, 1 msg/sec steady with burst 3.
/// Lost on restart; that's acceptable.
#[derive(Debug, Clone)]
pub struct TokenBucket {
    tokens: f64,
    last_update: Instant,
    capacity: f64,
    refill_per_sec: f64,
}

impl TokenBucket {
    pub fn new(capacity: f64, refill_per_sec: f64) -> Self {
        Self {
            tokens: capacity,
            last_update: Instant::now(),
            capacity,
            refill_per_sec,
        }
    }

    pub fn default_per_recipient() -> Self {
        Self::new(BUCKET_CAPACITY, BUCKET_REFILL_PER_SEC)
    }

    /// Attempt to consume one token. Returns true on success, false if throttled.
    pub fn try_consume(&mut self) -> bool {
        self.try_consume_at(Instant::now())
    }

    fn try_consume_at(&mut self, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.last_update).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
        self.last_update = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// Outbound row shape returned by Supabase REST. Optional columns tolerate the
/// pre-migration schema so `cargo check` still passes when the columns do not
/// yet exist — we log a warning and skip in that case.
#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code)]
pub struct OutboundRow {
    pub id: String,
    pub phone_number: String,
    pub body: String,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub attempt_count: i32,
    #[serde(default)]
    pub attempted_at: Option<String>,
    #[serde(default)]
    pub delivered_at: Option<String>,
    #[serde(default)]
    pub dead_lettered_at: Option<String>,
    #[serde(default)]
    pub channel_delivered: Option<String>,
    #[serde(default)]
    pub error_reason: Option<String>,
    #[serde(default)]
    pub created_at: Option<String>,
}

pub struct OutboundWorker {
    client: Client,
    supabase_url: String,
    service_role_key: String,
    phone_filter: Option<String>,
    chat_db_path: PathBuf,
    buckets: Arc<Mutex<HashMap<String, TokenBucket>>>,
    in_flight: Arc<Mutex<usize>>,
    degraded: Option<Arc<DegradedState>>,
    observed: Option<Arc<ObservedState>>,
    /// When the last *conclusive* schema probe completed. Transient failures
    /// don't reset this, so they re-probe every tick.
    last_probe_at: Arc<Mutex<Option<Instant>>>,
    probe_interval: Duration,
    /// When true, skips the actual AppleScript send — used by integration tests.
    dry_run: bool,
    /// BlueBubbles client for outbound 1:1 sends (W3). When `Some`, every
    /// row routes through `bb.send_text` first and falls back to the
    /// AppleScript path on any BB failure. When `None`, behavior is
    /// byte-for-byte identical to the pre-W3 worker.
    bluebubbles: Option<Arc<BlueBubblesClient>>,
}

impl OutboundWorker {
    pub fn new(
        supabase_url: String,
        service_role_key: String,
        phone_filter: Option<String>,
        chat_db_path: PathBuf,
    ) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            client,
            supabase_url,
            service_role_key,
            phone_filter,
            chat_db_path,
            buckets: Arc::new(Mutex::new(HashMap::new())),
            in_flight: Arc::new(Mutex::new(0)),
            degraded: None,
            observed: None,
            last_probe_at: Arc::new(Mutex::new(None)),
            probe_interval: SCHEMA_PROBE_INTERVAL,
            dry_run: false,
            bluebubbles: None,
        }
    }

    /// Attach a BlueBubbles client. With BB configured, each outbound row
    /// is routed through `bb.send_text` first and falls back to the
    /// AppleScript path on any BB failure (W3).
    pub fn with_bluebubbles(mut self, client: Option<Arc<BlueBubblesClient>>) -> Self {
        self.bluebubbles = client;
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

    #[cfg(test)]
    pub fn with_dry_run(mut self) -> Self {
        self.dry_run = true;
        self
    }

    #[cfg(test)]
    pub fn with_probe_interval(mut self, interval: Duration) -> Self {
        self.probe_interval = interval;
        self
    }

    /// One poll cycle. Fetches pending rows, filters by backoff readiness,
    /// attempts to claim and deliver each in order.
    pub async fn tick(&self) -> anyhow::Result<usize> {
        if !self.ensure_schema_ok().await {
            return Ok(0);
        }
        let rows = self.fetch_pending().await?;
        if rows.is_empty() {
            return Ok(0);
        }
        debug!(count = rows.len(), "Fetched pending outbound rows");

        let now = chrono::Utc::now();
        let mut delivered = 0usize;
        for row in rows {
            if !is_ready_to_retry(row.attempt_count, row.attempted_at.as_deref(), now) {
                debug!(id = %row.id, attempt_count = row.attempt_count, "Skipping: backoff not elapsed");
                continue;
            }
            if !self.consume_token(&row.phone_number).await {
                debug!(phone = %row.phone_number, id = %row.id, "Throttled: leaving row unclaimed");
                continue;
            }
            match self.deliver_one(row).await {
                Ok(true) => delivered += 1,
                Ok(false) => {}
                Err(e) => warn!(error = %e, "deliver_one error"),
            }
        }
        Ok(delivered)
    }

    /// Poll until shutdown is signaled. Waits `interval` between ticks.
    pub async fn run(self: Arc<Self>, interval: Duration, shutdown: ShutdownToken) {
        info!("Outbound worker started");
        loop {
            if shutdown.is_triggered() {
                break;
            }
            match self.tick().await {
                Ok(n) if n > 0 => info!(delivered = n, "Outbound tick"),
                Ok(_) => {}
                Err(e) => warn!(error = %e, "Outbound tick failed"),
            }
            // Sleep cancellable by shutdown.
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = shutdown.wait() => break,
            }
        }
        info!("Outbound worker stopped");
    }

    /// Drain in-flight sends (wait up to `timeout`).
    pub async fn drain(&self, timeout: Duration) {
        let start = Instant::now();
        loop {
            let count = *self.in_flight.lock().await;
            if count == 0 {
                return;
            }
            if start.elapsed() >= timeout {
                warn!(in_flight = count, "Outbound drain timed out");
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn consume_token(&self, phone: &str) -> bool {
        let mut buckets = self.buckets.lock().await;
        let bucket = buckets
            .entry(phone.to_string())
            .or_insert_with(TokenBucket::default_per_recipient);
        bucket.try_consume()
    }

    async fn deliver_one(&self, row: OutboundRow) -> anyhow::Result<bool> {
        let claimed = match self.claim_row(&row).await? {
            Some(r) => r,
            None => {
                debug!(id = %row.id, "Claim raced — row already advanced");
                return Ok(false);
            }
        };

        // Track in-flight for graceful drain.
        {
            let mut n = self.in_flight.lock().await;
            *n += 1;
        }
        let result = self.send_and_record(&claimed).await;
        {
            let mut n = self.in_flight.lock().await;
            *n = n.saturating_sub(1);
        }
        result
    }

    /// Record the result of a Supabase request — updates `supabase_reachable`
    /// in observability and flips the `SUPABASE_AUTH_REJECTED` degraded flag
    /// on 401/403 (set) or any 2xx (clear).
    fn record_supabase_result(&self, status: reqwest::StatusCode) {
        if let Some(ref obs) = self.observed {
            obs.record_supabase(status.is_success());
        }
        if let Some(ref d) = self.degraded {
            let code = status.as_u16();
            if code == 401 || code == 403 {
                d.set(SUPABASE_AUTH_REJECTED);
            } else if status.is_success()
                && d.current().as_deref() == Some(SUPABASE_AUTH_REJECTED)
            {
                d.clear();
            }
        }
    }

    /// Record a Supabase network-layer failure (no response received).
    /// Treated as "not reachable" for observability; does not touch auth
    /// degraded flag because we don't know the cause.
    fn record_supabase_network_error(&self) {
        if let Some(ref obs) = self.observed {
            obs.record_supabase(false);
        }
    }

    /// Returns `true` if outbound polling should proceed this tick. Runs the
    /// schema probe if due; on transient failures the probe is retried on the
    /// next tick (no cooldown). On a conclusive result the degraded state is
    /// updated and the cooldown starts.
    async fn ensure_schema_ok(&self) -> bool {
        let should_probe = {
            let last = self.last_probe_at.lock().await;
            match *last {
                None => true,
                Some(t) => t.elapsed() >= self.probe_interval,
            }
        };
        if !should_probe {
            return self
                .degraded
                .as_ref()
                .map(|d| d.current().as_deref() != Some(SUPABASE_SCHEMA_INCOMPATIBLE))
                .unwrap_or(true);
        }
        let outcome = self.probe_schema().await;
        let (conclusive, ok_to_fetch) = match outcome {
            ProbeOutcome::Ok => {
                if let Some(ref obs) = self.observed {
                    obs.record_supabase(true);
                }
                if let Some(ref d) = self.degraded {
                    let curr = d.current();
                    if matches!(
                        curr.as_deref(),
                        Some(SUPABASE_SCHEMA_INCOMPATIBLE) | Some(SUPABASE_AUTH_REJECTED)
                    ) {
                        info!("Supabase schema probe OK — resuming outbound polling");
                        d.clear();
                    }
                }
                (true, true)
            }
            ProbeOutcome::SchemaIncompatible { body } => {
                if let Some(ref obs) = self.observed {
                    obs.record_supabase(false);
                }
                if let Some(ref d) = self.degraded {
                    if d.current().as_deref() != Some(SUPABASE_SCHEMA_INCOMPATIBLE) {
                        info!(
                            body = %body,
                            "Outbound queue columns not present in Supabase — outbound polling paused. Inbound forwarding still active."
                        );
                    }
                    d.set(SUPABASE_SCHEMA_INCOMPATIBLE);
                }
                (true, false)
            }
            ProbeOutcome::AuthRejected { status } => {
                if let Some(ref obs) = self.observed {
                    obs.record_supabase(false);
                }
                if let Some(ref d) = self.degraded {
                    if d.current().as_deref() != Some(SUPABASE_AUTH_REJECTED) {
                        warn!(
                            status = status,
                            "Supabase rejected the service-role key on schema probe — outbound polling paused"
                        );
                    }
                    d.set(SUPABASE_AUTH_REJECTED);
                }
                (true, false)
            }
            ProbeOutcome::Transient { reason } => {
                warn!(reason = %reason, "Supabase schema probe inconclusive — will retry next tick");
                (false, false)
            }
        };
        if conclusive {
            *self.last_probe_at.lock().await = Some(Instant::now());
        }
        ok_to_fetch
    }

    /// `GET /rest/v1/messages?select=idempotency_key&limit=0`. A 200 means the
    /// outbound-queue columns are present; a 400 with "does not exist" in the
    /// body means they aren't (consumer app hasn't shipped the schema yet).
    async fn probe_schema(&self) -> ProbeOutcome {
        let url = format!("{}/rest/v1/messages", self.supabase_url);
        let resp = self
            .client
            .get(&url)
            .header("apikey", &self.service_role_key)
            .header("Authorization", format!("Bearer {}", self.service_role_key))
            .query(&[("select", "idempotency_key"), ("limit", "0")])
            .send()
            .await;

        let resp = match resp {
            Ok(r) => r,
            Err(e) => return ProbeOutcome::Transient { reason: format!("network: {}", e) },
        };

        let status = resp.status();
        if status.is_success() {
            return ProbeOutcome::Ok;
        }
        let code = status.as_u16();
        let body = resp.text().await.unwrap_or_default();
        if code == 401 || code == 403 {
            return ProbeOutcome::AuthRejected { status: code };
        }
        if code == 400 && body.to_lowercase().contains("does not exist") {
            return ProbeOutcome::SchemaIncompatible { body };
        }
        ProbeOutcome::Transient {
            reason: format!("status={} body={}", code, body),
        }
    }

    async fn send_and_record(&self, row: &OutboundRow) -> anyhow::Result<bool> {
        // "Exactly once" on crash-mid-send: if a prior attempt already put this
        // message on the wire, chat.db will have an outgoing row matching the
        // text+phone within the last minute. In that case skip the send and
        // just mark delivered. See PRD exit criteria for M4.
        if row.attempt_count > 1 {
            match recently_sent_to(&self.chat_db_path, &row.phone_number, &row.body) {
                Ok(true) => {
                    info!(id = %row.id, phone = %row.phone_number, "Detected prior delivery in chat.db — marking delivered without re-send");
                    self.mark_delivered(&row.id).await?;
                    return Ok(true);
                }
                Ok(false) => {}
                Err(e) => warn!(error = %e, "chat.db dedup check failed, sending anyway"),
            }
        }

        let phone = row.phone_number.clone();
        let body = row.body.clone();
        let send_result: anyhow::Result<()> = if self.dry_run {
            Ok(())
        } else {
            // W3: route through BB when configured; the new
            // `sender::send_message` falls back to the AppleScript path
            // on any BB failure (transport, timeout, 4xx, 5xx) so an
            // SMS-only recipient still gets delivered via Continuity.
            sender::send_message(
                &self.chat_db_path,
                &phone,
                &body,
                self.bluebubbles.as_deref(),
            )
            .await
        };

        match send_result {
            Ok(()) => {
                info!(
                    id = %row.id,
                    phone = %row.phone_number,
                    idempotency_key = ?row.idempotency_key,
                    attempt_count = row.attempt_count,
                    "Delivered outbound via bridge"
                );
                self.mark_delivered(&row.id).await?;
                if let Some(ref obs) = self.observed {
                    obs.record_outbound_send();
                }
                Ok(true)
            }
            Err(e) => {
                let reason = e.to_string();
                error!(
                    id = %row.id,
                    phone = %row.phone_number,
                    attempt_count = row.attempt_count,
                    error = %reason,
                    "Outbound send failed"
                );
                if row.attempt_count >= MAX_ATTEMPTS {
                    self.mark_dead_lettered(&row.id, &reason).await?;
                } else {
                    self.mark_error(&row.id, &reason).await?;
                }
                Ok(false)
            }
        }
    }

    /// Fetch rows where `delivered_at IS NULL AND dead_lettered_at IS NULL`.
    async fn fetch_pending(&self) -> anyhow::Result<Vec<OutboundRow>> {
        let url = format!("{}/rest/v1/messages", self.supabase_url);
        let mut query = vec![
            ("direction", "eq.outbound".to_string()),
            ("delivered_at", "is.null".to_string()),
            ("dead_lettered_at", "is.null".to_string()),
            ("order", "created_at.asc".to_string()),
            ("limit", "100".to_string()),
            (
                "select",
                "id,phone_number,body,idempotency_key,attempt_count,attempted_at,delivered_at,dead_lettered_at,channel_delivered,error_reason,created_at".to_string(),
            ),
        ];
        if let Some(ref p) = self.phone_filter {
            query.push(("phone_number", format!("eq.{}", p)));
        }
        let resp = match self
            .client
            .get(&url)
            .header("apikey", &self.service_role_key)
            .header("Authorization", format!("Bearer {}", self.service_role_key))
            .query(&query)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                self.record_supabase_network_error();
                return Err(e.into());
            }
        };

        let status = resp.status();
        self.record_supabase_result(status);
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow::anyhow!("Supabase fetch failed: {} — {}", status, body));
        }
        let rows: Vec<OutboundRow> = resp.json().await?;
        Ok(rows)
    }

    /// Atomic claim via optimistic concurrency: PATCH that matches only rows
    /// whose `attempt_count` still equals the value we observed. Two racing
    /// workers cannot both succeed because the second finds the version
    /// changed.
    async fn claim_row(&self, row: &OutboundRow) -> anyhow::Result<Option<OutboundRow>> {
        let url = format!("{}/rest/v1/messages", self.supabase_url);
        let new_count = row.attempt_count + 1;
        let now = chrono::Utc::now().to_rfc3339();
        let body = serde_json::json!({
            "attempt_count": new_count,
            "attempted_at": now,
            "channel_attempted": "bridge",
        });
        let query = vec![
            ("id", format!("eq.{}", row.id)),
            ("delivered_at", "is.null".to_string()),
            ("dead_lettered_at", "is.null".to_string()),
            ("attempt_count", format!("eq.{}", row.attempt_count)),
        ];
        let resp = match self
            .client
            .patch(&url)
            .header("apikey", &self.service_role_key)
            .header("Authorization", format!("Bearer {}", self.service_role_key))
            .header("Content-Type", "application/json")
            .header("Prefer", "return=representation")
            .query(&query)
            .json(&body)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                self.record_supabase_network_error();
                return Err(e.into());
            }
        };

        let status = resp.status();
        self.record_supabase_result(status);
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow::anyhow!("Supabase claim failed: {} — {}", status, text));
        }
        let updated: Vec<OutboundRow> = resp.json().await?;
        Ok(updated.into_iter().next())
    }

    async fn mark_delivered(&self, id: &str) -> anyhow::Result<()> {
        self.patch_row(
            id,
            serde_json::json!({
                "channel_delivered": "bridge",
                "delivered_at": chrono::Utc::now().to_rfc3339(),
                "error_reason": serde_json::Value::Null,
            }),
        )
        .await
    }

    async fn mark_error(&self, id: &str, reason: &str) -> anyhow::Result<()> {
        self.patch_row(
            id,
            serde_json::json!({
                "error_reason": truncate_reason(reason),
            }),
        )
        .await
    }

    async fn mark_dead_lettered(&self, id: &str, reason: &str) -> anyhow::Result<()> {
        self.patch_row(
            id,
            serde_json::json!({
                "error_reason": truncate_reason(reason),
                "dead_lettered_at": chrono::Utc::now().to_rfc3339(),
            }),
        )
        .await
    }

    async fn patch_row(&self, id: &str, body: serde_json::Value) -> anyhow::Result<()> {
        let url = format!("{}/rest/v1/messages", self.supabase_url);
        let query = vec![("id", format!("eq.{}", id))];
        let resp = match self
            .client
            .patch(&url)
            .header("apikey", &self.service_role_key)
            .header("Authorization", format!("Bearer {}", self.service_role_key))
            .header("Content-Type", "application/json")
            .query(&query)
            .json(&body)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                self.record_supabase_network_error();
                return Err(e.into());
            }
        };
        let status = resp.status();
        self.record_supabase_result(status);
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow::anyhow!("Supabase patch failed: {} — {}", status, text));
        }
        Ok(())
    }
}

fn truncate_reason(s: &str) -> String {
    const MAX: usize = 500;
    if s.len() <= MAX {
        s.to_string()
    } else {
        let mut out = s.chars().take(MAX).collect::<String>();
        out.push('…');
        out
    }
}

/// Look for an outgoing message to `phone` with body `text` within the last
/// 120 seconds. Used to detect that a previous attempt already put the
/// message on the wire before Bridge crashed.
fn recently_sent_to(chat_db_path: &Path, phone: &str, text: &str) -> anyhow::Result<bool> {
    use rusqlite::Connection;
    const APPLE_EPOCH_OFFSET: i64 = 978_307_200;
    let now_unix = chrono::Utc::now().timestamp();
    let cutoff_apple_ns = (now_unix - 120 - APPLE_EPOCH_OFFSET) * 1_000_000_000;

    let conn = Connection::open_with_flags(
        chat_db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;

    let digits: String = phone.chars().filter(|c| c.is_ascii_digit()).collect();
    let suffix = if digits.len() >= 10 {
        format!("%{}", &digits[digits.len() - 10..])
    } else {
        format!("%{}", digits)
    };

    let mut stmt = conn.prepare(
        "SELECT COUNT(*) FROM message m
         LEFT JOIN handle h ON m.handle_id = h.ROWID
         WHERE m.is_from_me = 1
           AND m.date > ?1
           AND m.text = ?2
           AND (h.id LIKE ?3 OR h.id = ?4)",
    )?;
    let count: i64 = stmt.query_row(
        rusqlite::params![cutoff_apple_ns, text, suffix, phone],
        |row| row.get(0),
    )?;
    Ok(count > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_schedule_progression() {
        assert_eq!(backoff_for(1), Duration::from_secs(2));
        assert_eq!(backoff_for(2), Duration::from_secs(5));
        assert_eq!(backoff_for(3), Duration::from_secs(15));
        assert_eq!(backoff_for(4), Duration::from_secs(60));
        assert_eq!(backoff_for(5), Duration::from_secs(300));
        // attempt_count beyond the schedule clamps to the last value
        assert_eq!(backoff_for(99), Duration::from_secs(300));
        // attempt_count of 0 / negative should not panic
        assert_eq!(backoff_for(0), Duration::from_secs(2));
        assert_eq!(backoff_for(-5), Duration::from_secs(2));
    }

    #[test]
    fn is_ready_to_retry_zero_attempts() {
        let now = chrono::Utc::now();
        assert!(is_ready_to_retry(0, None, now));
    }

    #[test]
    fn is_ready_to_retry_waits_for_backoff() {
        let now = chrono::Utc::now();
        let recent = (now - chrono::Duration::seconds(1)).to_rfc3339();
        // attempt=1, backoff=2s, 1s elapsed → not ready
        assert!(!is_ready_to_retry(1, Some(&recent), now));

        let old = (now - chrono::Duration::seconds(10)).to_rfc3339();
        // attempt=1, backoff=2s, 10s elapsed → ready
        assert!(is_ready_to_retry(1, Some(&old), now));

        // attempt=4, backoff=60s, 10s elapsed → not ready
        assert!(!is_ready_to_retry(4, Some(&old), now));

        let very_old = (now - chrono::Duration::seconds(120)).to_rfc3339();
        // attempt=4, backoff=60s, 120s elapsed → ready
        assert!(is_ready_to_retry(4, Some(&very_old), now));
    }

    #[test]
    fn token_bucket_consumes_burst_then_refills() {
        let mut b = TokenBucket::new(3.0, 1.0);
        // Burst 3: three fast tries all succeed
        assert!(b.try_consume_at(Instant::now()));
        assert!(b.try_consume_at(Instant::now()));
        assert!(b.try_consume_at(Instant::now()));
        // 4th should fail because we're drained and no time has passed
        assert!(!b.try_consume_at(Instant::now()));
    }

    #[test]
    fn token_bucket_refills_over_time() {
        let mut b = TokenBucket::new(3.0, 1.0);
        let start = Instant::now();
        // Drain the burst
        for _ in 0..3 {
            assert!(b.try_consume_at(start));
        }
        assert!(!b.try_consume_at(start));
        // After 1 second, one token is back
        let later = start + Duration::from_secs(1);
        assert!(b.try_consume_at(later));
        // But not two
        assert!(!b.try_consume_at(later));
        // After another second, one more
        let later2 = later + Duration::from_secs(1);
        assert!(b.try_consume_at(later2));
    }

    #[test]
    fn token_bucket_caps_at_capacity() {
        let mut b = TokenBucket::new(3.0, 1.0);
        // Drain and then wait a long time
        for _ in 0..3 {
            b.try_consume();
        }
        let far_future = Instant::now() + Duration::from_secs(3600);
        // Still can only burst 3
        assert!(b.try_consume_at(far_future));
        assert!(b.try_consume_at(far_future));
        assert!(b.try_consume_at(far_future));
        assert!(!b.try_consume_at(far_future));
    }

    #[test]
    fn truncate_reason_leaves_short_strings() {
        assert_eq!(truncate_reason("hello"), "hello");
    }

    #[test]
    fn truncate_reason_clips_long_strings() {
        let s = "x".repeat(1000);
        let out = truncate_reason(&s);
        assert!(out.chars().count() <= 501);
        assert!(out.ends_with('…'));
    }

    // -------------------------------------------------------------------
    // HTTP integration tests against a mock Supabase
    // -------------------------------------------------------------------

    use crate::bluebubbles::BlueBubblesClient;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn test_worker(server_uri: String) -> OutboundWorker {
        OutboundWorker::new(
            server_uri,
            "test-key".to_string(),
            None,
            PathBuf::from("/nonexistent/chat.db"),
        )
        .with_dry_run()
    }

    /// W3: with BB configured, an outbound row delivered via the worker
    /// produces exactly one POST to BB's `/api/v1/message/text`. Bypasses
    /// `dry_run` so the real send path runs end-to-end through
    /// `sender::send_message`. attempt_count=1 keeps `send_and_record`
    /// from poking at chat.db for the duplicate-detection probe.
    #[tokio::test]
    async fn send_and_record_routes_through_bluebubbles_when_configured() {
        let bb_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/text"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"data":{"guid":"m"}}"#))
            .expect(1)
            .mount(&bb_server)
            .await;
        let bb = Arc::new(BlueBubblesClient::new_for_test(bb_server.uri(), "pw"));

        let supabase = MockServer::start().await;
        // mark_delivered PATCH — the only Supabase call after a successful send.
        Mock::given(method("PATCH"))
            .and(path("/rest/v1/messages"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&supabase)
            .await;

        let worker = OutboundWorker::new(
            supabase.uri(),
            "test-key".to_string(),
            None,
            PathBuf::from("/nonexistent/chat.db"),
        )
        .with_bluebubbles(Some(bb));

        let row = OutboundRow {
            id: "row-1".into(),
            phone_number: "+18005551212".into(),
            body: "hello via BB".into(),
            idempotency_key: None,
            attempt_count: 1,
            attempted_at: None,
            delivered_at: None,
            dead_lettered_at: None,
            channel_delivered: None,
            error_reason: None,
            created_at: None,
        };

        let delivered = worker.send_and_record(&row).await.unwrap();
        assert!(delivered, "BB success should mark the row delivered");
        // expect(1) on BB mock verified at server drop.
        drop(bb_server);
    }

    /// W3 cardinal rule: with BB unconfigured, the worker takes the
    /// existing AppleScript path and never touches a BB endpoint.
    /// Verified structurally — no BB mock is mounted, so any BB hit
    /// would fail wiremock's default-404 (and the send wouldn't mark
    /// delivered). We exercise the full path with `dry_run` so the test
    /// doesn't drive Messages.app on the dev machine.
    #[tokio::test]
    async fn send_and_record_skips_bluebubbles_when_unconfigured() {
        let supabase = MockServer::start().await;
        Mock::given(method("PATCH"))
            .and(path("/rest/v1/messages"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&supabase)
            .await;

        let worker = test_worker(supabase.uri()); // dry_run, no BB

        let row = OutboundRow {
            id: "row-1".into(),
            phone_number: "+18005551212".into(),
            body: "no BB here".into(),
            idempotency_key: None,
            attempt_count: 1,
            attempted_at: None,
            delivered_at: None,
            dead_lettered_at: None,
            channel_delivered: None,
            error_reason: None,
            created_at: None,
        };

        let delivered = worker.send_and_record(&row).await.unwrap();
        assert!(delivered, "dry_run path returns Ok and marks delivered");
    }

    /// Mount a probe mock that returns 200 (schema OK). Call from any tick
    /// test that expects normal outbound polling to proceed.
    async fn mount_probe_ok(server: &MockServer) {
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .and(query_param("select", "idempotency_key"))
            .and(query_param("limit", "0"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn fetch_pending_hits_right_filters() {
        let server = MockServer::start().await;
        let rows_json = serde_json::json!([{
            "id": "1",
            "phone_number": "+15551234567",
            "body": "hi",
            "attempt_count": 0,
        }]);
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .and(query_param("direction", "eq.outbound"))
            .and(query_param("delivered_at", "is.null"))
            .and(query_param("dead_lettered_at", "is.null"))
            .respond_with(ResponseTemplate::new(200).set_body_json(rows_json))
            .expect(1)
            .mount(&server)
            .await;
        let worker = test_worker(server.uri());
        let rows = worker.fetch_pending().await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "1");
    }

    #[tokio::test]
    async fn claim_row_sends_optimistic_concurrency_check() {
        let server = MockServer::start().await;
        let row = OutboundRow {
            id: "row-1".into(),
            phone_number: "+15551112222".into(),
            body: "hello".into(),
            idempotency_key: Some("idem-1".into()),
            attempt_count: 2,
            attempted_at: None,
            delivered_at: None,
            dead_lettered_at: None,
            channel_delivered: None,
            error_reason: None,
            created_at: None,
        };
        // Only one worker wins: returns the updated row.
        let updated = serde_json::json!([{
            "id": "row-1",
            "phone_number": "+15551112222",
            "body": "hello",
            "attempt_count": 3,
        }]);
        Mock::given(method("PATCH"))
            .and(path("/rest/v1/messages"))
            .and(query_param("id", "eq.row-1"))
            .and(query_param("delivered_at", "is.null"))
            .and(query_param("dead_lettered_at", "is.null"))
            .and(query_param("attempt_count", "eq.2"))
            .respond_with(ResponseTemplate::new(200).set_body_json(updated))
            .expect(1)
            .mount(&server)
            .await;

        let worker = test_worker(server.uri());
        let claimed = worker.claim_row(&row).await.unwrap();
        assert!(claimed.is_some());
        assert_eq!(claimed.unwrap().attempt_count, 3);
    }

    #[tokio::test]
    async fn claim_returns_none_when_already_claimed() {
        // Simulates a race: the `attempt_count=eq.2` predicate matches zero
        // rows because another worker already bumped it to 3. Supabase
        // returns HTTP 200 with an empty array.
        let server = MockServer::start().await;
        let row = OutboundRow {
            id: "row-1".into(),
            phone_number: "+15551112222".into(),
            body: "hello".into(),
            idempotency_key: None,
            attempt_count: 2,
            attempted_at: None,
            delivered_at: None,
            dead_lettered_at: None,
            channel_delivered: None,
            error_reason: None,
            created_at: None,
        };
        Mock::given(method("PATCH"))
            .and(path("/rest/v1/messages"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
            .expect(1)
            .mount(&server)
            .await;
        let worker = test_worker(server.uri());
        let claimed = worker.claim_row(&row).await.unwrap();
        assert!(claimed.is_none(), "second worker must not see the row");
    }

    #[tokio::test]
    async fn fetch_pending_bubbles_supabase_5xx() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
            .expect(1)
            .mount(&server)
            .await;
        let worker = test_worker(server.uri());
        let err = worker.fetch_pending().await.err().unwrap();
        let msg = err.to_string();
        assert!(msg.contains("500"), "expected 500 in error: {msg}");
    }

    #[tokio::test]
    async fn tick_delivers_row_and_marks_delivered() {
        let server = MockServer::start().await;
        mount_probe_ok(&server).await;
        let pending = serde_json::json!([{
            "id": "row-a",
            "phone_number": "+15550001111",
            "body": "test message",
            "attempt_count": 0,
            "attempted_at": null,
        }]);
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .and(query_param("direction", "eq.outbound"))
            .respond_with(ResponseTemplate::new(200).set_body_json(pending))
            .expect(1)
            .mount(&server)
            .await;

        // Claim PATCH — returns the claimed row.
        Mock::given(method("PATCH"))
            .and(path("/rest/v1/messages"))
            .and(query_param("id", "eq.row-a"))
            .and(query_param("attempt_count", "eq.0"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([{
                "id": "row-a",
                "phone_number": "+15550001111",
                "body": "test message",
                "attempt_count": 1,
            }])))
            .expect(1)
            .mount(&server)
            .await;

        // Mark delivered PATCH.
        Mock::given(method("PATCH"))
            .and(path("/rest/v1/messages"))
            .and(query_param("id", "eq.row-a"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        let worker = test_worker(server.uri());
        let delivered = worker.tick().await.unwrap();
        assert_eq!(delivered, 1);
    }

    #[tokio::test]
    async fn supabase_401_sets_degraded_flag() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .respond_with(ResponseTemplate::new(401).set_body_string("{\"msg\":\"unauthorized\"}"))
            .mount(&server)
            .await;

        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(true));
        let worker = test_worker(server.uri())
            .with_observability(degraded.clone(), observed.clone());
        let err = worker.fetch_pending().await.err();
        assert!(err.is_some());
        assert_eq!(degraded.current().as_deref(), Some(SUPABASE_AUTH_REJECTED));
        assert_eq!(*observed.supabase_reachable.read().unwrap(), Some(false));
    }

    #[tokio::test]
    async fn supabase_403_sets_degraded_flag() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .respond_with(ResponseTemplate::new(403))
            .mount(&server)
            .await;

        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(true));
        let worker = test_worker(server.uri())
            .with_observability(degraded.clone(), observed.clone());
        let _ = worker.fetch_pending().await;
        assert_eq!(degraded.current().as_deref(), Some(SUPABASE_AUTH_REJECTED));
    }

    #[tokio::test]
    async fn supabase_2xx_clears_auth_rejected_flag() {
        // First request 401, second request 200 — the degraded flag set by
        // the first must be cleared when the second succeeds.
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .respond_with(ResponseTemplate::new(401))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
            .mount(&server)
            .await;

        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(true));
        let worker = test_worker(server.uri())
            .with_observability(degraded.clone(), observed.clone());
        let _ = worker.fetch_pending().await;
        assert_eq!(degraded.current().as_deref(), Some(SUPABASE_AUTH_REJECTED));
        let _ = worker.fetch_pending().await;
        assert_eq!(degraded.current(), None);
        assert_eq!(*observed.supabase_reachable.read().unwrap(), Some(true));
    }

    #[tokio::test]
    async fn supabase_500_does_not_set_auth_flag() {
        // Server errors are NOT auth-rejections; degraded stays clear.
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;

        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(true));
        let worker = test_worker(server.uri())
            .with_observability(degraded.clone(), observed.clone());
        let _ = worker.fetch_pending().await;
        assert_eq!(degraded.current(), None);
        assert_eq!(*observed.supabase_reachable.read().unwrap(), Some(false));
    }

    #[tokio::test]
    async fn tick_skips_rows_in_backoff_window() {
        let server = MockServer::start().await;
        mount_probe_ok(&server).await;
        let recent = chrono::Utc::now().to_rfc3339();
        let pending = serde_json::json!([{
            "id": "row-b",
            "phone_number": "+15550002222",
            "body": "wait",
            "attempt_count": 3,
            "attempted_at": recent,
        }]);
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .and(query_param("direction", "eq.outbound"))
            .respond_with(ResponseTemplate::new(200).set_body_json(pending))
            .expect(1)
            .mount(&server)
            .await;
        // No PATCH mock — if tick tried to claim, wiremock would 404 and
        // bubble an error; the test asserts that tick completes cleanly.
        let worker = test_worker(server.uri());
        let delivered = worker.tick().await.unwrap();
        assert_eq!(delivered, 0);
    }

    // -------------------------------------------------------------------
    // Schema-probe tests (pause outbound worker when the consumer app
    // hasn't shipped the outbound-queue columns yet)
    // -------------------------------------------------------------------

    #[tokio::test]
    async fn schema_probe_ok_worker_polls() {
        let server = MockServer::start().await;
        mount_probe_ok(&server).await;

        let pending = serde_json::json!([{
            "id": "row-ok",
            "phone_number": "+15550000001",
            "body": "hello",
            "attempt_count": 0,
        }]);
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .and(query_param("direction", "eq.outbound"))
            .respond_with(ResponseTemplate::new(200).set_body_json(pending))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("PATCH"))
            .and(path("/rest/v1/messages"))
            .and(query_param("id", "eq.row-ok"))
            .and(query_param("attempt_count", "eq.0"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([{
                "id": "row-ok",
                "phone_number": "+15550000001",
                "body": "hello",
                "attempt_count": 1,
            }])))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("PATCH"))
            .and(path("/rest/v1/messages"))
            .and(query_param("id", "eq.row-ok"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(true));
        let worker = test_worker(server.uri())
            .with_observability(degraded.clone(), observed.clone());
        let delivered = worker.tick().await.unwrap();
        assert_eq!(delivered, 1);
        assert!(degraded.current().is_none(), "schema-ok probe should not set degraded");
    }

    #[tokio::test]
    async fn schema_probe_column_missing_worker_pauses() {
        let server = MockServer::start().await;
        // Probe returns Postgres's canonical "column does not exist" error.
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .and(query_param("select", "idempotency_key"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "code": "42703",
                "message": "column messages.idempotency_key does not exist"
            })))
            .expect(1)
            .mount(&server)
            .await;
        // No outbound-list mock: if tick tried to fetch, wiremock would 404
        // and bubble an error, failing the test.

        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(true));
        let worker = test_worker(server.uri())
            .with_observability(degraded.clone(), observed.clone());
        let delivered = worker.tick().await.unwrap();
        assert_eq!(delivered, 0);
        assert_eq!(
            degraded.current().as_deref(),
            Some(SUPABASE_SCHEMA_INCOMPATIBLE),
            "column-missing probe must mark degraded"
        );
    }

    #[tokio::test]
    async fn schema_probe_transient_5xx_not_degraded() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .and(query_param("select", "idempotency_key"))
            .respond_with(ResponseTemplate::new(500).set_body_string("upstream down"))
            .expect(1)
            .mount(&server)
            .await;

        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(true));
        let worker = test_worker(server.uri())
            .with_observability(degraded.clone(), observed.clone());
        let delivered = worker.tick().await.unwrap();
        assert_eq!(delivered, 0);
        assert!(
            degraded.current().is_none(),
            "transient 5xx must not set degraded"
        );
    }

    #[tokio::test]
    async fn schema_probe_auth_rejected() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .and(query_param("select", "idempotency_key"))
            .respond_with(ResponseTemplate::new(401).set_body_string(r#"{"message":"JWT expired"}"#))
            .expect(1)
            .mount(&server)
            .await;

        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(true));
        let worker = test_worker(server.uri())
            .with_observability(degraded.clone(), observed.clone());
        let delivered = worker.tick().await.unwrap();
        assert_eq!(delivered, 0);
        assert_eq!(
            degraded.current().as_deref(),
            Some(SUPABASE_AUTH_REJECTED),
            "401 must set auth-rejected, distinct from schema-incompatible"
        );
    }

    #[tokio::test]
    async fn schema_transition_incompatible_to_ok() {
        // First probe returns 400 column-missing; second returns 200. The
        // worker should flip from paused to polling. `up_to_n_times(1)`
        // causes the first mock to drop out after one match so the second
        // takes over.
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .and(query_param("select", "idempotency_key"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "code": "42703",
                "message": "column messages.idempotency_key does not exist"
            })))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .and(query_param("select", "idempotency_key"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
            .mount(&server)
            .await;
        // After probe flips to OK, the fetch call returns empty so no claim/deliver.
        Mock::given(method("GET"))
            .and(path("/rest/v1/messages"))
            .and(query_param("direction", "eq.outbound"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
            .mount(&server)
            .await;

        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(true));
        // Zero-duration probe interval so the second tick re-probes immediately.
        let worker = test_worker(server.uri())
            .with_observability(degraded.clone(), observed.clone())
            .with_probe_interval(Duration::from_millis(0));

        let _ = worker.tick().await.unwrap();
        assert_eq!(
            degraded.current().as_deref(),
            Some(SUPABASE_SCHEMA_INCOMPATIBLE),
            "first tick: schema pre-M4, must pause"
        );

        let _ = worker.tick().await.unwrap();
        assert!(
            degraded.current().is_none(),
            "second tick: schema shipped, must resume"
        );
    }
}
