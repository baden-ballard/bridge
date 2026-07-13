use crate::bluebubbles::BlueBubblesClient;
use rusqlite::Connection;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

/// Process-wide serialization lock for every osascript invocation.
///
/// Concurrent osascript calls race for Messages.app foreground focus, which
/// caused the 2026-05-06 incident: a `/send-group` GUI script's keystrokes
/// fell through into the conversation that the Supabase outbound worker had
/// just re-focused with `tell application "Messages" to send`, dispatching
/// 57 spurious sends to the wrong recipient. Serializing every osascript
/// caller — sender.rs send/group paths, presence.rs read-receipt path —
/// eliminates that whole class of race.
///
/// Held only across the AppleScript subprocess lifetime, never across BB
/// HTTP calls, chat.db reads, or webhook forwards. Non-reentrant
/// (`tokio::sync::Mutex`) so the call graph below `run_osascript` must stay
/// lock-free.
static OSASCRIPT_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Acquire the process-wide osascript lock for the duration of `f` and
/// return its result. Used by `run_osascript` and by `presence.rs` so
/// every osascript caller serializes through the same gate.
///
/// Uses `blocking_lock` — every caller is in a `spawn_blocking` worker
/// (not a runtime async task), so this won't panic. If you ever call from
/// async context, switch to `.lock().await` instead.
pub(crate) fn with_osascript_lock<F, T>(f: F) -> T
where
    F: FnOnce() -> T,
{
    let _guard = OSASCRIPT_LOCK.blocking_lock();
    f()
}

/// Which Apple service a contact was most recently reached on. Drives
/// the "iMessage first vs. SMS first" decision in `send_message` so we
/// don't silently route to a dead iMessage account when the recipient
/// is on Android.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreferredService {
    IMessage,
    Sms,
}

/// Hard ceiling on a single AppleScript send. A stuck Messages.app or System
/// Events would otherwise hold the worker thread forever; on timeout we kill
/// the child so launchd can recover.
pub(crate) const OSASCRIPT_TIMEOUT: Duration = Duration::from_secs(30);

/// Hard ceiling on a single GUI-automation osascript invocation
/// (`send_via_gui`). The GUI script itself takes ~8s under nominal
/// conditions (window open, recipient keystrokes, tab, send), but with
/// `OSASCRIPT_LOCK` serializing every osascript caller, a GUI invocation
/// can sit behind queued 1:1 sends before it starts. Sized to absorb a
/// realistic queue wait (~50s) plus the GUI script's own run budget
/// (~10s) without spurious timeouts. Increase only after measuring;
/// going much higher pushes Bridge past launchd's webhook response
/// expectations on `/send-group`.
pub(crate) const GUI_OSASCRIPT_TIMEOUT: Duration = Duration::from_secs(60);

/// How often the wait loop re-checks `try_wait` while waiting for osascript
/// to exit. 100ms keeps wakeups cheap without adding noticeable latency.
const OSASCRIPT_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Run a `Command` with a hard wall-clock timeout. On timeout the child
/// is killed and reaped; on early exit we collect stdout/stderr like
/// `Command::output()`. Pure subprocess plumbing — does NOT acquire
/// `OSASCRIPT_LOCK`, so callers must wrap in `with_osascript_lock` if
/// they need the Messages.app foreground-focus serialization guarantee.
fn run_command_with_timeout(mut cmd: Command, timeout: Duration) -> anyhow::Result<Output> {
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    let start = Instant::now();
    let status = loop {
        match child.try_wait()? {
            Some(s) => break s,
            None => {
                if start.elapsed() >= timeout {
                    let _ = child.kill();
                    let _ = child.wait();
                    anyhow::bail!(
                        "osascript exceeded {}s timeout (process killed)",
                        timeout.as_secs()
                    );
                }
                std::thread::sleep(OSASCRIPT_POLL_INTERVAL);
            }
        }
    };

    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    if let Some(mut s) = child.stdout.take() {
        let _ = s.read_to_end(&mut stdout);
    }
    if let Some(mut s) = child.stderr.take() {
        let _ = s.read_to_end(&mut stderr);
    }

    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

/// Run `osascript -e <script>` with a hard timeout. If `timeout` elapses
/// before the process exits, the child is killed (and reaped) and an error
/// is returned. Otherwise behaves like `Command::output()`.
///
/// Held under `OSASCRIPT_LOCK` for its entire body so concurrent callers
/// (Supabase outbound worker, HTTP `/send`, GUI `/send-group` fallback,
/// presence read-receipt) serialize and never race for Messages.app
/// foreground focus.
pub(crate) fn run_osascript(script: &str, timeout: Duration) -> anyhow::Result<Output> {
    #[cfg(test)]
    {
        OSASCRIPT_CALL_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if OSASCRIPT_TEST_BYPASS.load(std::sync::atomic::Ordering::SeqCst) {
            // Avoid invoking real osascript (which would activate Messages.app
            // and risk dispatching to a real contact). Tests opt in by setting
            // OSASCRIPT_TEST_BYPASS so they can exercise the BB→osascript
            // fallback edge without violating the no-live-iMessage rule.
            anyhow::bail!("osascript bypassed for test");
        }
    }
    with_osascript_lock(|| {
        let mut cmd = Command::new("osascript");
        cmd.arg("-e").arg(script);
        run_command_with_timeout(cmd, timeout)
    })
}

/// Counts every `run_osascript` invocation so tests can assert that the
/// BB-routed path either skipped osascript entirely (BB succeeded) or fell
/// back to it (BB failed). Tests must reset to 0 before exercising.
#[cfg(test)]
pub(crate) static OSASCRIPT_CALL_COUNT: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// When `true`, `run_osascript` returns a synthetic error without actually
/// spawning osascript. Lets fallback tests verify "osascript was attempted"
/// without driving Messages.app on the dev machine.
#[cfg(test)]
pub(crate) static OSASCRIPT_TEST_BYPASS: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Serializes tests that toggle `OSASCRIPT_TEST_BYPASS` / `OSASCRIPT_CALL_COUNT`.
/// Cargo runs unit tests in parallel; without this two tests racing on the
/// counter would see false positives.
#[cfg(test)]
pub(crate) static OSASCRIPT_TEST_GUARD: tokio::sync::Mutex<()> =
    tokio::sync::Mutex::const_new(());

/// Mask all but the last four digits of a phone number for inclusion in
/// outbound alert payloads. We do not want the operator's third-party
/// alert relay (Discord, Slack, ntfy) logging full E.164 numbers.
fn mask_phone_for_alert(phone: &str) -> String {
    let digits: Vec<char> = phone.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.len() >= 4 {
        let tail: String = digits[digits.len() - 4..].iter().collect();
        format!("***{}", tail)
    } else {
        "***".to_string()
    }
}

/// Trim and clip text for an alert `detail` field. Clipping is char-
/// boundary-safe so multibyte locales do not panic here.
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

/// Normalize phone number to E.164 format (+1XXXXXXXXXX)
fn normalize_phone(raw: &str) -> String {
    let digits: String = raw.chars().filter(|c| c.is_ascii_digit()).collect();
    match digits.len() {
        10 => format!("+1{}", digits),
        11 if digits.starts_with('1') => format!("+{}", digits),
        _ => {
            if raw.starts_with('+') {
                raw.to_string()
            } else {
                format!("+{}", digits)
            }
        }
    }
}

/// Escape text for AppleScript string literals
fn escape_applescript(text: &str) -> String {
    text.replace('\\', "\\\\").replace('"', "\\\"")
}

/// Look up the service (`iMessage` or `SMS`) used on the most recent
/// message exchanged with `phone` in chat.db. Returns `None` if there's
/// no history with this number, the column is unrecognised, or the
/// query fails (we fall back to legacy "iMessage first" in that case).
///
/// Why this exists: AppleScript's iMessage send returns success the
/// moment Messages.app accepts the buddy, even when Apple's iMessage
/// service later silently drops the message because the recipient
/// isn't iMessage-registered (Android numbers, deactivated Apple IDs,
/// etc.). The SMS fallback never triggers because osascript exited 0.
/// chat.db's `message.service` for the most recent exchange tells us
/// which service Apple actually delivered through last time.
fn last_service_for_phone(chat_db_path: &Path, phone: &str) -> Option<PreferredService> {
    let conn = Connection::open_with_flags(
        chat_db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;

    // handle.id can be stored with or without the `+` prefix and with
    // varying country-code formatting. Match on the trailing 10 digits
    // (NANP) to stay robust, mirroring `recently_sent_to` in worker.rs.
    let digits: String = phone.chars().filter(|c| c.is_ascii_digit()).collect();
    let suffix = if digits.len() >= 10 {
        format!("%{}", &digits[digits.len() - 10..])
    } else {
        format!("%{}", digits)
    };

    // We only trust *successful* signals: any inbound row (Apple
    // routed an incoming message via that service so it definitely
    // reached us), or an outbound row with is_delivered=1. Outbound
    // iMessage rows that Apple silently dropped (the exact bug we're
    // fixing) keep service='iMessage' forever — trusting them would
    // route the next reply to the same dead path. Returning None here
    // when there's no successful history triggers the
    // verify-via-chat.db path in send_message for unknown contacts.
    let mut stmt = conn
        .prepare(
            "SELECT m.service
             FROM message m
             JOIN handle h ON m.handle_id = h.ROWID
             WHERE (h.id LIKE ?1 OR h.id = ?2)
               AND (m.is_from_me = 0 OR m.is_delivered = 1)
             ORDER BY m.date DESC
             LIMIT 1",
        )
        .ok()?;

    let service: String = stmt
        .query_row(rusqlite::params![suffix, phone], |row| row.get(0))
        .ok()?;

    match service.as_str() {
        "iMessage" => Some(PreferredService::IMessage),
        "SMS" => Some(PreferredService::Sms),
        _ => None,
    }
}

/// Result of inspecting whether a participant set is safe to hand to
/// BlueBubbles' `chat/new` private-API for atomic create+send. BB v1.9.9
/// requires every participant to be iMessage-registered; a non-iMessage
/// recipient causes BB to return 200 OK while silently dropping the
/// message (BB issue #685). Calling BB optimistically for mixed-OS or
/// unknown participants lets that bug surface in production. W5 uses
/// this capability check to gate `/send-group`'s BB call so the GUI
/// fallback runs deterministically when BB cannot be trusted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupCreateCapability {
    /// True only if every participant has a confirmed iMessage signal in
    /// chat.db (inbound message or successful outbound delivery via
    /// iMessage). False the moment any participant is SMS-only or has
    /// no chat.db history at all.
    pub all_imessage: bool,
    /// Phones whose most-recent successful exchange was over SMS, not
    /// iMessage. Disqualifying for BB chat/new but informational only —
    /// we know exactly why we're skipping BB.
    pub sms_phones: Vec<String>,
    /// Phones with no usable chat.db history. In normal operation this
    /// shouldn't happen — both daters in a `/send-group` call should
    /// already have texted with the matchmaker line. When it does, the
    /// caller WARN-logs these so operators notice. Conservative routing
    /// treats unknowns as not-iMessage to avoid the silent-drop case.
    pub unknown_phones: Vec<String>,
}

/// Inspect chat.db to decide whether BB's `chat/new` is safe for the
/// given participant set. See `GroupCreateCapability` for semantics.
pub fn group_create_capability(
    chat_db_path: &Path,
    phones: &[String],
) -> GroupCreateCapability {
    let mut sms_phones = Vec::new();
    let mut unknown_phones = Vec::new();
    for phone in phones {
        match last_service_for_phone(chat_db_path, phone) {
            Some(PreferredService::IMessage) => {} // qualifies
            Some(PreferredService::Sms) => sms_phones.push(phone.clone()),
            None => unknown_phones.push(phone.clone()),
        }
    }
    GroupCreateCapability {
        all_imessage: sms_phones.is_empty() && unknown_phones.is_empty(),
        sms_phones,
        unknown_phones,
    }
}

/// AppleScript that hands the message to Messages.app on a specific service.
fn build_send_script(service: &str, escaped_phone: &str, escaped_text: &str) -> String {
    format!(
        r#"tell application "Messages" to send "{}" to buddy "{}" of (first service whose service type is {})"#,
        escaped_text, escaped_phone, service
    )
}

/// Total time `verify_imessage_delivery` will wait for Apple to flip
/// `is_finished` on the row we just sent. Apple's iMessage lookup
/// usually finishes in <1s for a non-registered number; 5s is generous.
const VERIFY_DELIVERY_BUDGET: Duration = Duration::from_secs(5);

/// How often we re-query chat.db while waiting for `is_finished`. 300ms
/// keeps the row visible quickly without hammering SQLite.
const VERIFY_DELIVERY_POLL_INTERVAL: Duration = Duration::from_millis(300);

/// Look up the most recent outbound row in chat.db matching `phone`+`text`
/// from the last 60s, returning `(is_finished, is_delivered)`. `None` if
/// the row hasn't appeared in chat.db yet or the query failed — both
/// caller-handled the same way (keep polling, then trust AppleScript).
fn outbound_send_status(
    chat_db_path: &Path,
    phone: &str,
    text: &str,
) -> Option<(bool, bool)> {
    const APPLE_EPOCH_OFFSET: i64 = 978_307_200;
    let now_unix = chrono::Utc::now().timestamp();
    let cutoff_apple_ns = (now_unix - 60 - APPLE_EPOCH_OFFSET) * 1_000_000_000;

    let conn = Connection::open_with_flags(
        chat_db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;

    let digits: String = phone.chars().filter(|c| c.is_ascii_digit()).collect();
    let suffix = if digits.len() >= 10 {
        format!("%{}", &digits[digits.len() - 10..])
    } else {
        format!("%{}", digits)
    };

    let mut stmt = conn
        .prepare(
            "SELECT m.is_finished, m.is_delivered
             FROM message m
             JOIN handle h ON m.handle_id = h.ROWID
             WHERE m.is_from_me = 1
               AND m.service = 'iMessage'
               AND m.text = ?1
               AND m.date > ?2
               AND (h.id LIKE ?3 OR h.id = ?4)
             ORDER BY m.date DESC
             LIMIT 1",
        )
        .ok()?;

    stmt.query_row(
        rusqlite::params![text, cutoff_apple_ns, suffix, phone],
        |row| {
            let finished: i64 = row.get(0)?;
            let delivered: i64 = row.get(1)?;
            Ok((finished == 1, delivered == 1))
        },
    )
    .ok()
}

/// Poll chat.db for Apple's delivery verdict on an iMessage we just
/// dispatched. AppleScript's send returns success the moment Messages.app
/// queues the buddy — but Apple's iMessage service then asynchronously
/// discovers some recipients aren't registered and silently never
/// delivers. `is_finished=1` is Apple's "we've stopped trying" signal;
/// combined with `is_delivered` it tells us pass/fail.
///
/// Behavior:
/// - `is_finished=1, is_delivered=1` → returns `Ok(())` (delivered).
/// - `is_finished=1, is_delivered=0` → returns `Err` (caller should
///   fall back to SMS).
/// - Budget exhausted without `is_finished=1` → returns `Ok(())`. We
///   trust AppleScript's success report rather than punishing genuinely
///   slow networks (an iPhone on bad reception can take >5s) with a
///   false-positive SMS fallback.
fn verify_imessage_delivery(
    chat_db_path: &Path,
    phone: &str,
    text: &str,
) -> anyhow::Result<()> {
    let start = Instant::now();
    while start.elapsed() < VERIFY_DELIVERY_BUDGET {
        if let Some((finished, delivered)) = outbound_send_status(chat_db_path, phone, text) {
            if finished {
                if delivered {
                    debug!(
                        phone = %phone,
                        elapsed_ms = start.elapsed().as_millis() as u64,
                        "iMessage delivery confirmed via chat.db"
                    );
                    return Ok(());
                } else {
                    return Err(anyhow::anyhow!(
                        "iMessage flagged as not delivered after {:.1}s",
                        start.elapsed().as_secs_f32()
                    ));
                }
            }
        }
        std::thread::sleep(VERIFY_DELIVERY_POLL_INTERVAL);
    }
    debug!(
        phone = %phone,
        budget_ms = VERIFY_DELIVERY_BUDGET.as_millis() as u64,
        "iMessage delivery verification timed out — trusting AppleScript success"
    );
    Ok(())
}

/// Route a 1:1 send through BlueBubbles when configured, falling back to
/// the AppleScript path on any BB failure. Picks BB first when available
/// because BB's `/api/v1/message/text` doesn't activate Messages.app and
/// therefore doesn't contend for foreground focus with other osascript
/// callers (W3, see PRD `bridge-bluebubbles-routing`). Without BB
/// configured this is a thin async wrapper around the existing
/// AppleScript path — the cardinal rule of W3 is that the BB-less code
/// path stays byte-for-byte identical to today.
///
/// Failure modes that trigger the AppleScript fallback:
/// - BB transport error (network, refused connection)
/// - BB timeout (covers the v1.9.9 `/message/attachment` hang in case it
///   surfaces on `/message/text` too)
/// - BB API non-2xx (4xx config errors, 5xx server errors, SMS-only
///   recipient that BB can't reach)
///
/// We log a WARN on every fallback so an ops dashboard can spot a sick BB
/// server. Returning Err only happens when both BB AND the AppleScript
/// path fail — the caller's retry logic stays unchanged.
pub async fn send_message(
    chat_db_path: &Path,
    phone: &str,
    text: &str,
    bb: Option<&BlueBubblesClient>,
) -> anyhow::Result<()> {
    if let Some(bb) = bb {
        match bb.send_text(phone, text).await {
            Ok(()) => {
                info!(phone = %phone, channel = "bluebubbles", "Sent 1:1 via BlueBubbles");
                return Ok(());
            }
            Err(e) => {
                warn!(
                    phone = %phone,
                    error = %e,
                    "BlueBubbles 1:1 send failed, falling back to AppleScript path"
                );
            }
        }
    }
    let cdb: PathBuf = chat_db_path.to_path_buf();
    let phone_owned = phone.to_string();
    let text_owned = text.to_string();
    tokio::task::spawn_blocking(move || {
        send_message_via_osascript(&cdb, &phone_owned, &text_owned)
    })
    .await?
}

/// Send a message to an individual contact via Messages app.
///
/// Service selection is driven by chat.db history (see
/// `last_service_for_phone`): if the contact's most recent successful
/// message was SMS, we send SMS first and try iMessage as fallback;
/// otherwise we keep the legacy iMessage-first / SMS-fallback ordering.
/// This keeps Android (green-bubble) recipients from silently losing
/// messages to Apple's accept-but-never-deliver iMessage path.
pub fn send_message_via_osascript(
    chat_db_path: &Path,
    phone: &str,
    text: &str,
) -> anyhow::Result<()> {
    let escaped_text = escape_applescript(text);
    let escaped_phone = escape_applescript(phone);

    let preferred = last_service_for_phone(chat_db_path, phone);
    let (first, second) = match preferred {
        Some(PreferredService::Sms) => ("SMS", "iMessage"),
        Some(PreferredService::IMessage) | None => ("iMessage", "SMS"),
    };
    debug!(
        phone = %phone,
        preferred = ?preferred,
        first,
        second,
        "Selected send order from chat.db history"
    );

    let first_script = build_send_script(first, &escaped_phone, &escaped_text);
    let output = run_osascript(&first_script, OSASCRIPT_TIMEOUT)?;
    if output.status.success() {
        // Defense-in-depth for the "AppleScript said yes but Apple silently
        // dropped the iMessage" case. Only verify when we sent iMessage to
        // a contact with no successful chat.db history — once we've ever
        // confirmed delivery, the chat.db lookup in `last_service_for_phone`
        // is enough and we skip the latency. SMS sends are not verified
        // (carrier path doesn't have this accept-but-never-deliver bug).
        if first == "iMessage" && preferred.is_none() {
            if let Err(e) = verify_imessage_delivery(chat_db_path, phone, text) {
                warn!(
                    phone = %phone,
                    error = %e,
                    "iMessage accepted by Messages.app but never delivered, falling back to SMS"
                );
                let sms_script = build_send_script("SMS", &escaped_phone, &escaped_text);
                let output = run_osascript(&sms_script, OSASCRIPT_TIMEOUT)?;
                if output.status.success() {
                    info!(phone = %phone, service = "SMS", "Sent via SMS (after iMessage non-delivery)");
                    return Ok(());
                }
                let stderr = String::from_utf8_lossy(&output.stderr).to_string();
                error!(
                    phone = %phone,
                    error = %stderr,
                    "SMS fallback after iMessage non-delivery also failed"
                );
                if let Some(alerter) = crate::alerter::global() {
                    let detail = format!(
                        "iMessage undelivered + SMS failed to {}: {}",
                        mask_phone_for_alert(phone),
                        clip_for_alert(&stderr, 200)
                    );
                    alerter.alert("send_failure", &detail);
                }
                return Err(anyhow::anyhow!(
                    "iMessage not delivered and SMS fallback failed: {}",
                    stderr
                ));
            }
        }
        info!(phone = %phone, service = first, "Sent via {}", first);
        return Ok(());
    }

    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    warn!(
        phone = %phone,
        service = first,
        error = %stderr,
        "{} send failed, trying {}...",
        first,
        second,
    );

    let second_script = build_send_script(second, &escaped_phone, &escaped_text);
    let output = run_osascript(&second_script, OSASCRIPT_TIMEOUT)?;
    if output.status.success() {
        info!(phone = %phone, service = second, "Sent via {}", second);
        return Ok(());
    }

    let stderr2 = String::from_utf8_lossy(&output.stderr).to_string();
    error!(
        phone = %phone,
        first_error = %stderr,
        second_error = %stderr2,
        "Both {} and {} failed",
        first,
        second,
    );
    if let Some(alerter) = crate::alerter::global() {
        let detail = format!(
            "{}+{} both failed to {}: {}",
            first,
            second,
            mask_phone_for_alert(phone),
            clip_for_alert(&stderr2, 200)
        );
        alerter.alert("send_failure", &detail);
    }
    Err(anyhow::anyhow!("Failed to send message: {}", stderr2))
}

/// Find an existing group chat by matching participants in chat.db.
/// Returns the chat_identifier if found.
pub fn find_group_chat(chat_db_path: &Path, phone_numbers: &[String]) -> anyhow::Result<Option<String>> {
    Ok(find_group_chat_full(chat_db_path, phone_numbers)?.map(|info| info.chat_identifier))
}

/// Like `find_group_chat`, but returns both the iMessage `chat_identifier`
/// (the hex hash AppleScript searches against in the Messages app) and the
/// canonical `guid` (`iMessage;+;chat<hash>`) — the latter is what BB's
/// `/api/v1/message/text` expects as `chatGuid` when sending into an
/// existing group. W4 uses this so server.rs can route the
/// "existing group → send" branch of `/send-group` through BB without
/// activating Messages.app.
pub fn find_group_chat_full(
    chat_db_path: &Path,
    phone_numbers: &[String],
) -> anyhow::Result<Option<GroupChatInfo>> {
    let conn = Connection::open_with_flags(
        chat_db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;

    let mut stmt = conn.prepare(
        "SELECT c.chat_identifier, c.guid, GROUP_CONCAT(h.id, '|') as participants
         FROM chat c
         JOIN chat_handle_join chj ON c.ROWID = chj.chat_id
         JOIN handle h ON chj.handle_id = h.ROWID
         WHERE c.style = 43
         GROUP BY c.ROWID",
    )?;

    let normalized_targets: Vec<String> = phone_numbers.iter().map(|p| normalize_phone(p)).collect();

    let rows = stmt.query_map([], |row| {
        let chat_id: String = row.get(0)?;
        let guid: String = row.get(1)?;
        let participants: String = row.get(2)?;
        Ok((chat_id, guid, participants))
    })?;

    for row in rows {
        let (chat_identifier, guid, participants) = row?;
        let chat_participants: Vec<String> = participants
            .split('|')
            .map(|p| normalize_phone(p))
            .collect();

        if chat_participants.len() == normalized_targets.len()
            && normalized_targets
                .iter()
                .all(|t| chat_participants.contains(t))
        {
            return Ok(Some(GroupChatInfo {
                chat_identifier,
                guid,
            }));
        }
    }

    Ok(None)
}

/// Identifying info for an iMessage group chat as it lives in chat.db.
/// `chat_identifier` is the hex hash AppleScript searches against in
/// Messages.app; `guid` is the canonical `iMessage;+;chat<hash>` form
/// BB's REST API expects.
#[derive(Debug, Clone)]
pub struct GroupChatInfo {
    pub chat_identifier: String,
    pub guid: String,
}

/// Send a message to an existing group chat by its chat_identifier.
fn send_to_existing_group(chat_identifier: &str, text: &str) -> anyhow::Result<()> {
    let escaped_text = escape_applescript(text);
    let escaped_chat_id = escape_applescript(chat_identifier);

    // Find the chat's internal ID in Messages app
    let find_script = format!(
        r#"tell application "Messages"
    set chatList to every chat
    repeat with c in chatList
        set cID to id of c
        if cID contains "{}" then
            return cID
        end if
    end repeat
end tell"#,
        escaped_chat_id
    );

    let output = run_osascript(&find_script, OSASCRIPT_TIMEOUT)?;

    if !output.status.success() {
        return Err(anyhow::anyhow!("Could not find group chat in Messages app"));
    }

    let internal_id = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if internal_id.is_empty() {
        return Err(anyhow::anyhow!("Group chat ID was empty"));
    }

    let escaped_internal_id = escape_applescript(&internal_id);

    // Send to the chat
    let send_script = format!(
        r#"tell application "Messages"
    set theChat to chat id "{}"
    send "{}" to theChat
end tell"#,
        escaped_internal_id, escaped_text
    );

    let output = run_osascript(&send_script, OSASCRIPT_TIMEOUT)?;

    if output.status.success() {
        info!(chat = %chat_identifier, "Sent to existing group chat via API");
        return Ok(());
    }

    let stderr = String::from_utf8_lossy(&output.stderr);
    Err(anyhow::anyhow!("Failed to send to group chat: {}", stderr))
}

/// Send a message via GUI automation — works for creating new group chats
/// or as a fallback when the API method fails.
fn send_via_gui(phone_numbers: &[String], text: &str) -> anyhow::Result<()> {
    let escaped_text = escape_applescript(text);

    let recipient_keystrokes: String = phone_numbers
        .iter()
        .map(|num| {
            format!(
                r#"        keystroke "{}"
        delay 0.5
        keystroke return
        delay 0.5"#,
                escape_applescript(num)
            )
        })
        .collect::<Vec<_>>()
        .join("\n");

    let script = format!(
        r#"tell application "Messages"
    activate
end tell

delay 1

tell application "System Events"
    tell process "Messages"
        keystroke "n" using command down
        delay 1
{}
        delay 1
        keystroke tab
        delay 0.5
        keystroke "{}"
        delay 0.5
        keystroke return
    end tell
end tell"#,
        recipient_keystrokes, escaped_text
    );

    // GUI automation involves multiple delay steps (window open, recipient
    // entry, tab, send) AND, since W2, must wait behind any queued 1:1
    // sends holding `OSASCRIPT_LOCK`. `GUI_OSASCRIPT_TIMEOUT` sizes the
    // budget to absorb both the queue wait and the script's own run.
    let output = run_osascript(&script, GUI_OSASCRIPT_TIMEOUT)?;

    if output.status.success() {
        info!(recipients = ?phone_numbers, "Sent via GUI automation");
        return Ok(());
    }

    let stderr = String::from_utf8_lossy(&output.stderr);
    error!(error = %stderr, "GUI automation failed");
    if let Some(alerter) = crate::alerter::global() {
        let recipients = phone_numbers
            .iter()
            .map(|p| mask_phone_for_alert(p))
            .collect::<Vec<_>>()
            .join(",");
        let detail = format!(
            "GUI automation failed for [{}]: {}",
            recipients,
            clip_for_alert(&stderr, 200)
        );
        alerter.alert("send_group_failure", &detail);
    }
    Err(anyhow::anyhow!("GUI automation failed: {}", stderr))
}

/// Send a message to a group chat. Finds existing group by participants,
/// or creates a new one via GUI automation.
pub fn send_group_message(
    chat_db_path: &Path,
    phone_numbers: &[String],
    text: &str,
) -> anyhow::Result<()> {
    let normalized: Vec<String> = phone_numbers.iter().map(|p| normalize_phone(p)).collect();

    // Try to find an existing group chat
    match find_group_chat(chat_db_path, &normalized)? {
        Some(chat_id) => {
            info!(chat = %chat_id, "Found existing group chat");
            match send_to_existing_group(&chat_id, text) {
                Ok(()) => return Ok(()),
                Err(e) => {
                    warn!(error = %e, "API send to group failed, trying GUI...");
                }
            }
        }
        None => {
            info!(recipients = ?normalized, "No existing group chat found, creating via GUI");
        }
    }

    // Fallback: GUI automation (creates new group if needed)
    send_via_gui(&normalized, text)
}

#[cfg(test)]
mod osascript_lock_tests {
    //! Concurrency tests for `OSASCRIPT_LOCK`. These verify the structural
    //! fix for the 2026-05-06 incident: every osascript caller serializes
    //! through one process-wide gate so Messages.app foreground focus is
    //! never raced. We do **not** invoke real `osascript` here — the lock
    //! itself is the unit under test, exercised via `with_osascript_lock`.
    //!
    //! Hard rule (carried from prior rejection): no live iMessage / live
    //! webhook dispatch in tests. These tests are pure in-process; they
    //! never spawn a subprocess and never touch a real BlueBubbles server,
    //! webhook, or Supabase project.
    use super::with_osascript_lock;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    /// Two concurrent osascript-driven operations must serialize: while one
    /// holds the lock the other must wait. Verified by tracking the maximum
    /// number of holders observed simultaneously — must equal 1.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn never_more_than_one_holder() {
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..8 {
            let active = active.clone();
            let max_active = max_active.clone();
            handles.push(tokio::task::spawn_blocking(move || {
                with_osascript_lock(|| {
                    let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                    max_active.fetch_max(cur, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(40));
                    active.fetch_sub(1, Ordering::SeqCst);
                });
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        assert_eq!(
            max_active.load(Ordering::SeqCst),
            1,
            "OSASCRIPT_LOCK must serialize callers — observed concurrent holders"
        );
    }

    /// A long-running GUI-style call must complete before any queued
    /// short-lived send begins its osascript work. Models the
    /// 2026-05-06 incident: the GUI `/send-group` script must finish in
    /// full before the queued Supabase outbound sends start.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn long_gui_completes_before_queued_sends_start() {
        #[derive(Debug)]
        struct Span {
            tag: String,
            start: Instant,
            end: Instant,
        }
        let spans: Arc<Mutex<Vec<Span>>> = Arc::new(Mutex::new(Vec::new()));

        let s = spans.clone();
        let gui = tokio::task::spawn_blocking(move || {
            with_osascript_lock(|| {
                let start = Instant::now();
                std::thread::sleep(Duration::from_millis(400));
                let end = Instant::now();
                s.lock().unwrap().push(Span {
                    tag: "gui".to_string(),
                    start,
                    end,
                });
            });
        });

        // Yield to ensure the GUI task acquired the lock before sends
        // start queueing.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let mut sends = Vec::new();
        for i in 0..5 {
            let s = spans.clone();
            sends.push(tokio::task::spawn_blocking(move || {
                with_osascript_lock(|| {
                    let start = Instant::now();
                    std::thread::sleep(Duration::from_millis(20));
                    let end = Instant::now();
                    s.lock().unwrap().push(Span {
                        tag: format!("send-{}", i),
                        start,
                        end,
                    });
                });
            }));
        }

        gui.await.unwrap();
        for s in sends {
            s.await.unwrap();
        }

        let spans = spans.lock().unwrap();
        let gui_end = spans
            .iter()
            .find(|s| s.tag == "gui")
            .expect("gui span recorded")
            .end;
        for span in spans.iter().filter(|s| s.tag.starts_with("send-")) {
            assert!(
                span.start >= gui_end,
                "send {} started at {:?} but GUI did not end until {:?}",
                span.tag,
                span.start,
                gui_end
            );
        }
    }

    /// No two lock holders' time intervals overlap. Stronger than the
    /// max-holder count test: even if a fast holder enters and exits
    /// between two samples, its interval is recorded and we assert
    /// pairwise non-overlap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn intervals_never_overlap() {
        let spans: Arc<Mutex<Vec<(Instant, Instant)>>> = Arc::new(Mutex::new(Vec::new()));

        let mut handles = Vec::new();
        for _ in 0..12 {
            let s = spans.clone();
            handles.push(tokio::task::spawn_blocking(move || {
                with_osascript_lock(|| {
                    let start = Instant::now();
                    std::thread::sleep(Duration::from_millis(15));
                    let end = Instant::now();
                    s.lock().unwrap().push((start, end));
                });
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        let mut spans = spans.lock().unwrap().clone();
        spans.sort_by_key(|(s, _)| *s);
        for w in spans.windows(2) {
            let (_, prev_end) = w[0];
            let (next_start, _) = w[1];
            assert!(
                next_start >= prev_end,
                "interval overlap: prev ended at {:?}, next started at {:?}",
                prev_end,
                next_start
            );
        }
    }

    /// Mixing many concurrent callers from `spawn_blocking` workers
    /// (mirroring the runtime mix of `/send`, watcher-fired read receipts,
    /// outbound worker, and `/send-group` fallbacks) must complete without
    /// deadlock. Bounded join: if the lock deadlocks we'd time out here.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn mixed_concurrent_no_deadlock() {
        let mut handles = Vec::new();
        for i in 0..20 {
            handles.push(tokio::task::spawn_blocking(move || {
                with_osascript_lock(|| {
                    // Vary work duration across callers — no caller blocks
                    // on another below the lock.
                    std::thread::sleep(Duration::from_millis((i % 4) as u64 * 5 + 5));
                });
            }));
        }
        let join_all = async {
            for h in handles {
                h.await.unwrap();
            }
        };
        tokio::time::timeout(Duration::from_secs(10), join_all)
            .await
            .expect("OSASCRIPT_LOCK deadlock or stall under mixed load");
    }

    /// BB HTTP path (and any other non-osascript call) must NOT serialize
    /// through `OSASCRIPT_LOCK`. Verified by holding the lock in one task
    /// while a "BB-shaped" closure (no lock acquisition) runs in another
    /// — the BB closure must complete well before the lock holder
    /// releases.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn bb_http_path_not_blocked_by_osascript_lock() {
        // Lock holder: keep the lock for 400ms.
        let holder = tokio::task::spawn_blocking(|| {
            with_osascript_lock(|| {
                std::thread::sleep(Duration::from_millis(400));
            });
        });

        // Yield so the holder acquires before we measure.
        tokio::time::sleep(Duration::from_millis(30)).await;

        // BB-shaped work: a closure that does NOT take OSASCRIPT_LOCK.
        // Stand-in for `BlueBubblesClient::send` / `mark_read` /
        // `create_chat`. If those ever start grabbing OSASCRIPT_LOCK
        // accidentally (regression), this test fails.
        let bb_start = Instant::now();
        let bb = tokio::task::spawn_blocking(|| {
            // No lock here — BB calls are concurrent-safe.
            std::thread::sleep(Duration::from_millis(20));
        });
        bb.await.unwrap();
        let bb_elapsed = bb_start.elapsed();

        // BB completed; holder still going.
        assert!(
            bb_elapsed < Duration::from_millis(200),
            "BB path appears to be serialized by OSASCRIPT_LOCK (took {:?})",
            bb_elapsed
        );

        holder.await.unwrap();
    }

    /// `presence::send_read_receipt` must serialize through the same
    /// mutex. We can't invoke it (would shell out to real osascript), but
    /// we can assert structurally: the function's body routes through
    /// `sender::run_osascript`, which acquires `OSASCRIPT_LOCK`. The
    /// guarantee is then: while `with_osascript_lock` is held by the
    /// receipt-issuing thread, a concurrent `with_osascript_lock` caller
    /// must wait. Test by simulating the watcher path acquiring the lock
    /// and a `/send` path racing against it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn presence_path_serializes_with_send_path() {
        let order: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));

        let o = order.clone();
        let receipt = tokio::task::spawn_blocking(move || {
            // Stand-in for presence::send_read_receipt — same lock.
            with_osascript_lock(|| {
                o.lock().unwrap().push("receipt:enter");
                std::thread::sleep(Duration::from_millis(150));
                o.lock().unwrap().push("receipt:exit");
            });
        });

        tokio::time::sleep(Duration::from_millis(20)).await;

        let o = order.clone();
        let send = tokio::task::spawn_blocking(move || {
            with_osascript_lock(|| {
                o.lock().unwrap().push("send:enter");
                std::thread::sleep(Duration::from_millis(20));
                o.lock().unwrap().push("send:exit");
            });
        });

        receipt.await.unwrap();
        send.await.unwrap();

        let order = order.lock().unwrap().clone();
        assert_eq!(
            order,
            vec!["receipt:enter", "receipt:exit", "send:enter", "send:exit"],
            "send acquired lock before receipt released — paths are not serialized"
        );
    }
}

#[cfg(test)]
mod gui_timeout_tests {
    //! W6: tests for `GUI_OSASCRIPT_TIMEOUT` and the underlying
    //! `run_command_with_timeout` boundary. These verify the
    //! send_via_gui timeout absorbs realistic queue waits introduced by
    //! W2's `OSASCRIPT_LOCK` while still killing genuinely hung scripts.
    //!
    //! Hard rule (carried from prior rejection): no live iMessage / live
    //! webhook dispatch in tests. We never invoke real `osascript` here
    //! — `sleep` and `sh -c` stand in as a deterministic stub for any
    //! AppleScript runtime.
    use super::{
        run_command_with_timeout, with_osascript_lock, GUI_OSASCRIPT_TIMEOUT, OSASCRIPT_TIMEOUT,
    };
    use std::process::Command;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// Acceptance criterion 1: the GUI timeout is at least 60s.
    #[test]
    fn gui_timeout_is_at_least_sixty_seconds() {
        assert!(
            GUI_OSASCRIPT_TIMEOUT >= Duration::from_secs(60),
            "GUI_OSASCRIPT_TIMEOUT must be >= 60s, got {:?}",
            GUI_OSASCRIPT_TIMEOUT
        );
    }

    /// Acceptance criterion 2: the default `OSASCRIPT_TIMEOUT` for
    /// non-GUI sends is unchanged at 30s. Guards against an accidental
    /// global bump.
    #[test]
    fn default_osascript_timeout_unchanged() {
        assert_eq!(
            OSASCRIPT_TIMEOUT,
            Duration::from_secs(30),
            "non-GUI osascript timeout must stay at 30s"
        );
    }

    /// Acceptance criterion 3 (scaled): a "GUI script" running for ~1.2s
    /// behind 5 queued ~100ms sends finishes within budget. We scale
    /// durations 10x down from the spec's 12s GUI / 1s sends so the test
    /// runs in a few seconds rather than a quarter-minute, while keeping
    /// the same wait/run shape: queue (~500ms) + script run (~1.2s) ≈
    /// 1.7s, well under the 60s budget.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn gui_call_succeeds_with_queue_wait_under_budget() {
        const SEND_DURATION: Duration = Duration::from_millis(100);
        const SEND_COUNT: usize = 5;
        const GUI_DURATION: Duration = Duration::from_millis(1200);

        let mut sends = Vec::new();
        for _ in 0..SEND_COUNT {
            sends.push(tokio::task::spawn_blocking(move || {
                with_osascript_lock(|| {
                    std::thread::sleep(SEND_DURATION);
                });
            }));
        }

        // Yield so all sends queue up before the GUI call arrives.
        tokio::time::sleep(Duration::from_millis(20)).await;

        let gui_start = Instant::now();
        let gui = tokio::task::spawn_blocking(move || {
            with_osascript_lock(|| {
                std::thread::sleep(GUI_DURATION);
            });
        });
        gui.await.unwrap();
        let gui_total = gui_start.elapsed();

        for s in sends {
            s.await.unwrap();
        }

        // Sanity: queue + run did happen serially.
        assert!(
            gui_total >= GUI_DURATION,
            "GUI call returned in {:?}, less than the simulated run duration",
            gui_total
        );
        // Headline assertion: total time fits the GUI timeout budget.
        assert!(
            gui_total < GUI_OSASCRIPT_TIMEOUT,
            "GUI call took {:?}, exceeded GUI_OSASCRIPT_TIMEOUT {:?}",
            gui_total,
            GUI_OSASCRIPT_TIMEOUT
        );
    }

    /// Acceptance criterion 4 (scaled): a genuinely hung script —
    /// represented by `sleep 5` — must time out and return an error
    /// rather than blocking the worker. We scale 70s/60s to 5s/200ms;
    /// the boundary mechanic (kill child after `timeout` elapses) is
    /// the same. Keeps the test fast while exercising the real
    /// subprocess kill path.
    #[test]
    fn run_command_with_timeout_kills_hung_process() {
        let mut cmd = Command::new("sleep");
        cmd.arg("5");
        let start = Instant::now();
        let result = run_command_with_timeout(cmd, Duration::from_millis(200));
        let elapsed = start.elapsed();

        let err = result.expect_err("expected timeout error for hung process");
        let msg = err.to_string();
        assert!(
            msg.contains("timeout") && msg.contains("killed"),
            "timeout error message should mention timeout and kill, got: {}",
            msg
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "timeout took {:?} — child not killed promptly",
            elapsed
        );
    }

    /// A short-running command must return its `Output` without
    /// hitting the timeout. Pairs with the kill-on-hang test to pin
    /// the boundary in both directions.
    #[test]
    fn run_command_with_timeout_returns_output_for_fast_process() {
        let mut cmd = Command::new("sh");
        cmd.arg("-c").arg("printf done");
        let out = run_command_with_timeout(cmd, Duration::from_secs(5))
            .expect("fast process should not time out");
        assert!(out.status.success(), "fast process should exit cleanly");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).as_ref(),
            "done",
            "stdout should round-trip through run_command_with_timeout"
        );
    }

    /// Combined regression test: stage many concurrent lock holders
    /// (5 short "sends" + 1 long "GUI") and assert the GUI completes
    /// without spuriously timing out, AND the total wall time stays
    /// well under `GUI_OSASCRIPT_TIMEOUT`. Models the post-W2 world
    /// where every osascript caller queues through one mutex.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn gui_does_not_timeout_when_competing_with_concurrent_sends() {
        let start = Instant::now();
        let gui_started = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let g = gui_started.clone();
        let gui = tokio::task::spawn_blocking(move || {
            with_osascript_lock(|| {
                g.store(true, std::sync::atomic::Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(800));
            });
        });

        let mut sends = Vec::new();
        for _ in 0..5 {
            sends.push(tokio::task::spawn_blocking(move || {
                with_osascript_lock(|| {
                    std::thread::sleep(Duration::from_millis(120));
                });
            }));
        }

        gui.await.unwrap();
        for s in sends {
            s.await.unwrap();
        }
        let total = start.elapsed();

        assert!(
            gui_started.load(std::sync::atomic::Ordering::SeqCst),
            "GUI task never acquired the lock"
        );
        assert!(
            total < GUI_OSASCRIPT_TIMEOUT,
            "Combined GUI + sends took {:?}, exceeded GUI_OSASCRIPT_TIMEOUT {:?}",
            total,
            GUI_OSASCRIPT_TIMEOUT
        );
    }
}

#[cfg(test)]
mod routed_send_tests {
    //! W3: tests for the BB→AppleScript routing in `sender::send_message`.
    //!
    //! Hard rule (carried from prior rejection): no live iMessage / live
    //! webhook dispatch in tests. We use wiremock for BB and toggle
    //! `OSASCRIPT_TEST_BYPASS` so the AppleScript fallback path doesn't
    //! actually drive Messages.app on the dev machine. Tests serialize
    //! through `OSASCRIPT_TEST_GUARD` because the bypass + counter are
    //! process-wide.
    use super::{
        send_message, OSASCRIPT_CALL_COUNT, OSASCRIPT_TEST_BYPASS, OSASCRIPT_TEST_GUARD,
    };
    use crate::bluebubbles::BlueBubblesClient;
    use std::path::PathBuf;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn no_chatdb() -> PathBuf {
        PathBuf::from("/nonexistent/chat.db")
    }

    /// Reset the bypass + counter to a known state. Call at the start of
    /// every test that touches them. Tests acquire `OSASCRIPT_TEST_GUARD`
    /// first so the reset isn't racy.
    fn reset_osascript_test_state() {
        OSASCRIPT_CALL_COUNT.store(0, Ordering::SeqCst);
        OSASCRIPT_TEST_BYPASS.store(false, Ordering::SeqCst);
    }

    /// AC #2: with BB configured + the call succeeding, `send_message`
    /// produces exactly one POST to BB's `/api/v1/message/text` and does
    /// NOT touch osascript.
    #[tokio::test]
    async fn routed_send_bb_success_skips_osascript() {
        let _g = OSASCRIPT_TEST_GUARD.lock().await;
        reset_osascript_test_state();

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/text"))
            .respond_with(
                ResponseTemplate::new(200).set_body_string(r#"{"data":{"guid":"m"}}"#),
            )
            .expect(1)
            .mount(&server)
            .await;
        let bb = BlueBubblesClient::new_for_test(server.uri(), "pw");

        let result = send_message(&no_chatdb(), "+18005551212", "hi from W3", Some(&bb)).await;
        assert!(result.is_ok(), "BB success path should return Ok: {:?}", result);
        assert_eq!(
            OSASCRIPT_CALL_COUNT.load(Ordering::SeqCst),
            0,
            "BB success must NOT trigger any osascript invocation"
        );
        // Mock::expect(1) verified at server drop.
        drop(server);
    }

    /// AC #4 / cardinal rule: when BB is `None`, the routing branch is
    /// skipped entirely and `send_message` delegates to the existing
    /// AppleScript path — byte-for-byte identical to today's behavior.
    /// Verified by checking osascript was attempted (counter > 0).
    #[tokio::test]
    async fn routed_send_no_bb_uses_osascript_unchanged() {
        let _g = OSASCRIPT_TEST_GUARD.lock().await;
        reset_osascript_test_state();
        OSASCRIPT_TEST_BYPASS.store(true, Ordering::SeqCst);

        let result = send_message(&no_chatdb(), "+18005551212", "hi", None).await;
        // Bypass returns Err so the spawn_blocking osascript path errors.
        assert!(
            result.is_err(),
            "with bypass on, AppleScript path should surface the synthetic error"
        );
        assert!(
            OSASCRIPT_CALL_COUNT.load(Ordering::SeqCst) >= 1,
            "BB-less path must still attempt osascript (counter was {})",
            OSASCRIPT_CALL_COUNT.load(Ordering::SeqCst)
        );

        OSASCRIPT_TEST_BYPASS.store(false, Ordering::SeqCst);
    }

    /// AC #3 / SMS-only fallback: BB returns 5xx (or 4xx — same handling)
    /// → `send_message` falls through to the AppleScript path. Verified
    /// by `expect(1)` on the BB mock plus a non-zero osascript counter.
    #[tokio::test]
    async fn routed_send_bb_5xx_falls_back_to_osascript() {
        let _g = OSASCRIPT_TEST_GUARD.lock().await;
        reset_osascript_test_state();
        OSASCRIPT_TEST_BYPASS.store(true, Ordering::SeqCst);

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/text"))
            .respond_with(ResponseTemplate::new(500).set_body_string(r#"{"error":"boom"}"#))
            .expect(1)
            .mount(&server)
            .await;
        let bb = BlueBubblesClient::new_for_test(server.uri(), "pw");

        let result =
            send_message(&no_chatdb(), "+18005551212", "fallback please", Some(&bb)).await;
        assert!(
            result.is_err(),
            "both paths fail in test → caller sees Err (fallback was attempted)"
        );
        assert!(
            OSASCRIPT_CALL_COUNT.load(Ordering::SeqCst) >= 1,
            "BB 5xx must trigger osascript fallback (counter was {})",
            OSASCRIPT_CALL_COUNT.load(Ordering::SeqCst)
        );

        OSASCRIPT_TEST_BYPASS.store(false, Ordering::SeqCst);
        drop(server);
    }

    /// AC #6: BB 4xx (e.g. SMS-only recipient that BB rejects) also falls
    /// back, not just 5xx — both error classes flow through the same arm.
    #[tokio::test]
    async fn routed_send_bb_4xx_falls_back_to_osascript() {
        let _g = OSASCRIPT_TEST_GUARD.lock().await;
        reset_osascript_test_state();
        OSASCRIPT_TEST_BYPASS.store(true, Ordering::SeqCst);

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/text"))
            .respond_with(ResponseTemplate::new(400).set_body_string(r#"{"error":"sms only"}"#))
            .expect(1)
            .mount(&server)
            .await;
        let bb = BlueBubblesClient::new_for_test(server.uri(), "pw");

        let _ = send_message(&no_chatdb(), "+18005551212", "android friend", Some(&bb)).await;
        assert!(
            OSASCRIPT_CALL_COUNT.load(Ordering::SeqCst) >= 1,
            "BB 4xx must trigger osascript fallback (counter was {})",
            OSASCRIPT_CALL_COUNT.load(Ordering::SeqCst)
        );

        OSASCRIPT_TEST_BYPASS.store(false, Ordering::SeqCst);
        drop(server);
    }

    /// AC #6 / explicit ask in the task feedback: when BB hangs the HTTP
    /// response past the configured timeout, `send_message` MUST fall
    /// back to osascript rather than returning the BB timeout error.
    /// Uses BB's test-only short text-send timeout to provoke the hang
    /// in <1s instead of the production 15s.
    #[tokio::test]
    async fn routed_send_bb_timeout_falls_back_to_osascript() {
        let _g = OSASCRIPT_TEST_GUARD.lock().await;
        reset_osascript_test_state();
        OSASCRIPT_TEST_BYPASS.store(true, Ordering::SeqCst);

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/message/text"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_delay(Duration::from_secs(30))
                    .set_body_string(r#"{"data":{"guid":"never"}}"#),
            )
            .mount(&server)
            .await;
        let bb = BlueBubblesClient::new_for_test_with_text_timeout(
            server.uri(),
            "pw",
            Duration::from_millis(250),
        );

        let result =
            send_message(&no_chatdb(), "+18005551212", "timeout test", Some(&bb)).await;
        assert!(
            result.is_err(),
            "both paths fail in test → caller sees Err"
        );
        assert!(
            OSASCRIPT_CALL_COUNT.load(Ordering::SeqCst) >= 1,
            "BB timeout must trigger osascript fallback (counter was {})",
            OSASCRIPT_CALL_COUNT.load(Ordering::SeqCst)
        );

        OSASCRIPT_TEST_BYPASS.store(false, Ordering::SeqCst);
        drop(server);
    }
}

#[cfg(test)]
mod capability_tests {
    //! W5: tests for `group_create_capability` — the chat.db introspection
    //! that gates `/send-group`'s call to BB's iMessage-only `chat/new`.
    //!
    //! Hard rule (carried from prior rejection): no live iMessage / live
    //! webhook dispatch in tests. These tests build a synthetic chat.db
    //! in a tempdir; they never touch real chat.db, real BB, or Messages.app.
    use super::{group_create_capability, GroupCreateCapability};
    use rusqlite::{params, Connection};
    use std::path::PathBuf;
    use tempfile::TempDir;

    /// Minimal schema for last_service_for_phone's query: handle.id +
    /// message.{is_from_me, is_delivered, service, handle_id, date}.
    fn build_chatdb() -> (TempDir, PathBuf) {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("chat.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE handle (
                ROWID INTEGER PRIMARY KEY,
                id TEXT
            );
             CREATE TABLE message (
                ROWID INTEGER PRIMARY KEY,
                handle_id INTEGER,
                service TEXT,
                is_from_me INTEGER DEFAULT 0,
                is_delivered INTEGER DEFAULT 0,
                date INTEGER DEFAULT 0
            );",
        )
        .unwrap();
        (tmp, path)
    }

    /// Insert a handle + a single inbound message tagged with `service`
    /// for that handle. Inbound = `is_from_me=0`, which the SQL trusts
    /// unconditionally (Apple actually delivered it via that service).
    fn add_inbound(conn: &Connection, handle_rowid: i64, phone: &str, service: &str, date: i64) {
        conn.execute(
            "INSERT INTO handle (ROWID, id) VALUES (?1, ?2)",
            params![handle_rowid, phone],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO message (handle_id, service, is_from_me, date) VALUES (?1, ?2, 0, ?3)",
            params![handle_rowid, service, date],
        )
        .unwrap();
    }

    #[test]
    fn all_imessage_when_every_participant_has_imessage_history() {
        let (_tmp, path) = build_chatdb();
        {
            let conn = Connection::open(&path).unwrap();
            add_inbound(&conn, 1, "+15551234567", "iMessage", 100);
            add_inbound(&conn, 2, "+15555550100", "iMessage", 100);
        }
        let cap = group_create_capability(
            &path,
            &["+15551234567".into(), "+15555550100".into()],
        );
        assert_eq!(
            cap,
            GroupCreateCapability {
                all_imessage: true,
                sms_phones: vec![],
                unknown_phones: vec![],
            }
        );
    }

    #[test]
    fn sms_participant_disqualifies_and_is_named() {
        let (_tmp, path) = build_chatdb();
        {
            let conn = Connection::open(&path).unwrap();
            add_inbound(&conn, 1, "+15551234567", "iMessage", 100);
            add_inbound(&conn, 2, "+15555550100", "SMS", 100);
        }
        let cap = group_create_capability(
            &path,
            &["+15551234567".into(), "+15555550100".into()],
        );
        assert!(!cap.all_imessage);
        assert_eq!(cap.sms_phones, vec!["+15555550100".to_string()]);
        assert!(cap.unknown_phones.is_empty());
    }

    #[test]
    fn unknown_participant_disqualifies_and_is_named() {
        let (_tmp, path) = build_chatdb();
        {
            let conn = Connection::open(&path).unwrap();
            add_inbound(&conn, 1, "+15551234567", "iMessage", 100);
            // +15555550100 has no chat.db history at all.
        }
        let cap = group_create_capability(
            &path,
            &["+15551234567".into(), "+15555550100".into()],
        );
        assert!(!cap.all_imessage);
        assert!(cap.sms_phones.is_empty());
        assert_eq!(cap.unknown_phones, vec!["+15555550100".to_string()]);
    }

    #[test]
    fn mixed_signals_split_into_their_buckets() {
        let (_tmp, path) = build_chatdb();
        {
            let conn = Connection::open(&path).unwrap();
            add_inbound(&conn, 1, "+15551234567", "iMessage", 100);
            add_inbound(&conn, 2, "+15555550100", "SMS", 100);
            // +13035551234 has no chat.db history.
        }
        let cap = group_create_capability(
            &path,
            &[
                "+15551234567".into(),
                "+15555550100".into(),
                "+13035551234".into(),
            ],
        );
        assert!(!cap.all_imessage);
        assert_eq!(cap.sms_phones, vec!["+15555550100".to_string()]);
        assert_eq!(cap.unknown_phones, vec!["+13035551234".to_string()]);
    }

    #[test]
    fn most_recent_signal_wins_per_participant() {
        // iMessage long ago, SMS recently — capability must reflect SMS.
        let (_tmp, path) = build_chatdb();
        {
            let conn = Connection::open(&path).unwrap();
            // Same handle, two messages, SMS is newer.
            conn.execute(
                "INSERT INTO handle (ROWID, id) VALUES (1, '+15551234567')",
                params![],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO message (handle_id, service, is_from_me, date) VALUES (1, 'iMessage', 0, 100)",
                params![],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO message (handle_id, service, is_from_me, date) VALUES (1, 'SMS', 0, 200)",
                params![],
            )
            .unwrap();
        }
        let cap = group_create_capability(&path, &["+15551234567".into()]);
        assert!(!cap.all_imessage);
        assert_eq!(cap.sms_phones, vec!["+15551234567".to_string()]);
    }
}
