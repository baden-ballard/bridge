use crate::degraded::{DegradedState, CHAT_DB_UNREADABLE};
use crate::effects::label_for_effect_id;
use crate::observability::ObservedState;
use rusqlite::{Connection, OptionalExtension};
use std::path::Path;
use tracing::{debug, info};

/// The set of events Bridge detects from a chat.db poll. Each variant maps
/// to a distinct webhook payload shape (see `webhook.rs`).
#[derive(Debug, Clone)]
pub enum InboundEvent {
    Message(InboundMessage),
    Tapback(InboundTapback),
    Attachment(InboundAttachment),
    ReadReceipt(InboundReadReceipt),
    Edited(InboundEdited),
    Unsent(InboundUnsent),
}

impl InboundEvent {
    pub fn phone(&self) -> &str {
        match self {
            InboundEvent::Message(m) => &m.phone,
            InboundEvent::Tapback(t) => &t.phone,
            InboundEvent::Attachment(a) => &a.phone,
            InboundEvent::ReadReceipt(r) => &r.phone,
            InboundEvent::Edited(e) => &e.phone,
            InboundEvent::Unsent(u) => &u.phone,
        }
    }

    /// The message.ROWID that triggered this event (used to advance the
    /// primary cursor). For read-receipt/edit/unsent events the row is an
    /// older message whose columns have updated — the cursor uses the
    /// Apple timestamp of the update, not this rowid.
    pub fn rowid(&self) -> i64 {
        match self {
            InboundEvent::Message(m) => m.rowid,
            InboundEvent::Tapback(t) => t.rowid,
            InboundEvent::Attachment(a) => a.rowid,
            InboundEvent::ReadReceipt(r) => r.rowid,
            InboundEvent::Edited(e) => e.rowid,
            InboundEvent::Unsent(u) => u.rowid,
        }
    }
}

/// A plain inbound text message. `reply_to` and `effect` are absent on
/// vanilla messages — that omission keeps the on-the-wire shape compatible
/// with webhook receivers that don't know about reply threading or effects.
#[derive(Debug, Clone)]
pub struct InboundMessage {
    pub rowid: i64,
    pub phone: String,
    pub text: String,
    pub timestamp_unix: i64,
    pub is_imessage: bool,
    pub reply_to: Option<ReplyTo>,
    pub effect: Option<Effect>,
}

#[derive(Debug, Clone)]
pub struct ReplyTo {
    /// GUID of the message being replied to (from `thread_originator_guid`).
    pub message_id: String,
    /// Optional part pointer (from `thread_originator_part`), e.g. "0:0:0".
    pub thread_originator_part: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Effect {
    /// "expressive" (from `expressive_send_style_id`) or
    /// "balloon" (from `balloon_bundle_id`).
    pub kind: String,
    /// Raw Apple identifier, always present.
    pub id: String,
    /// Friendly label (from `effects::label_for_effect_id`). `None` when
    /// Bridge does not recognize the ID — receivers still get the raw `id`.
    pub label: Option<String>,
}

#[derive(Debug, Clone)]
pub struct InboundTapback {
    pub rowid: i64,
    pub phone: String,
    pub reaction: String,
    pub action: String,
    pub target_message_id: String,
}

#[derive(Debug, Clone)]
pub struct InboundAttachment {
    pub rowid: i64,
    pub phone: String,
    /// Optional caption text (empty string when the bubble was media-only).
    pub text: String,
    pub attachments: Vec<AttachmentInfo>,
}

#[derive(Debug, Clone)]
pub struct AttachmentInfo {
    /// MIME type from `attachment.mime_type`. Empty when Apple didn't fill it.
    pub mime_type: String,
    /// Absolute path with tilde expanded. Readable from the same Mac.
    pub path: String,
    /// Basename of `path`.
    pub filename: String,
}

#[derive(Debug, Clone)]
pub struct InboundReadReceipt {
    /// ROWID of the outgoing message that was read.
    pub rowid: i64,
    pub phone: String,
    pub target_message_id: String,
}

#[derive(Debug, Clone)]
pub struct InboundEdited {
    pub rowid: i64,
    pub phone: String,
    pub target_message_id: String,
    pub new_text: String,
}

#[derive(Debug, Clone)]
pub struct InboundUnsent {
    pub rowid: i64,
    pub phone: String,
    pub target_message_id: String,
}

/// Normalize phone number to E.164 format (+1XXXXXXXXXX)
fn normalize_phone(raw: &str) -> String {
    let digits: String = raw.chars().filter(|c| c.is_ascii_digit()).collect();
    match digits.len() {
        10 => format!("+1{}", digits),
        11 if digits.starts_with('1') => format!("+{}", digits),
        _ => {
            // Already has + prefix or international
            if raw.starts_with('+') {
                raw.to_string()
            } else {
                format!("+{}", digits)
            }
        }
    }
}

/// Apple epoch offset: seconds between Unix epoch (1970) and Apple epoch (2001)
const APPLE_EPOCH_OFFSET: i64 = 978_307_200;

/// Convert Apple nanosecond timestamp to Unix epoch seconds
fn apple_ts_to_unix(apple_ns: i64) -> i64 {
    (apple_ns / 1_000_000_000) + APPLE_EPOCH_OFFSET
}

/// Extract plain text from NSAttributedString blob (attributedBody column).
/// The text is stored after a specific marker in the binary data.
fn extract_attributed_body(blob: &[u8]) -> Option<String> {
    let marker = b"NSString";
    if let Some(pos) = blob
        .windows(marker.len())
        .position(|w| w == marker)
    {
        let after = &blob[pos + marker.len()..];
        for offset in 0..10 {
            if offset >= after.len() {
                break;
            }
            let len_byte = after[offset] as usize;
            if len_byte > 0 && len_byte < 2000 && offset + 1 + len_byte <= after.len() {
                let candidate = &after[offset + 1..offset + 1 + len_byte];
                if let Ok(text) = std::str::from_utf8(candidate) {
                    let trimmed = text.trim();
                    if !trimmed.is_empty() && trimmed.chars().all(|c| !c.is_control() || c == '\n') {
                        return Some(trimmed.to_string());
                    }
                }
            }
        }
    }

    let text = String::from_utf8_lossy(blob);
    let mut best = String::new();
    let mut current = String::new();
    for ch in text.chars() {
        if ch.is_alphanumeric() || ch.is_whitespace() || ".,!?'-:;()".contains(ch) {
            current.push(ch);
        } else {
            if current.len() > best.len() {
                best = current.clone();
            }
            current.clear();
        }
    }
    if current.len() > best.len() {
        best = current;
    }
    let trimmed = best.trim().to_string();
    if trimmed.len() >= 2 {
        Some(trimmed)
    } else {
        None
    }
}

/// Expand a `~/...` path using $HOME. chat.db stores attachment paths with
/// the literal tilde — callers want an absolute path they can open.
fn expand_tilde(path: &str) -> String {
    if let Some(rest) = path.strip_prefix("~/") {
        if let Some(home) = dirs::home_dir() {
            return home.join(rest).to_string_lossy().to_string();
        }
    }
    path.to_string()
}

/// Map Apple's `associated_message_type` (2000–2005 add, 3000–3005 remove)
/// to (reaction, action). Returns `None` for unknown values — skipping the
/// row is safer than emitting a tapback with a bogus reaction string.
fn decode_tapback(associated_type: i64) -> Option<(&'static str, &'static str)> {
    let (action, base) = if (2000..=2005).contains(&associated_type) {
        ("added", associated_type - 2000)
    } else if (3000..=3005).contains(&associated_type) {
        ("removed", associated_type - 3000)
    } else {
        return None;
    };
    let reaction = match base {
        0 => "loved",
        1 => "liked",
        2 => "disliked",
        3 => "laughed",
        4 => "emphasized",
        5 => "questioned",
        _ => return None,
    };
    Some((reaction, action))
}

/// Strip Apple's `p:<part>/` or `bp:` prefix from an `associated_message_guid`
/// to recover the bare GUID. If no prefix is present, returns the input.
fn strip_associated_prefix(raw: &str) -> &str {
    if let Some(idx) = raw.rfind('/') {
        return &raw[idx + 1..];
    }
    if let Some(rest) = raw.strip_prefix("bp:") {
        return rest;
    }
    if let Some(rest) = raw.strip_prefix("p:") {
        return rest;
    }
    raw
}

/// Filename portion of an attachment path.
fn basename(path: &str) -> String {
    Path::new(path)
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default()
}

/// Get the current max ROWID in chat.db (for initializing state on first run)
pub fn get_max_rowid(chat_db_path: &Path) -> anyhow::Result<i64> {
    let conn = open_ro(chat_db_path)?;
    let max: i64 = conn.query_row("SELECT COALESCE(MAX(ROWID), 0) FROM message", [], |row| {
        row.get(0)
    })?;
    Ok(max)
}

/// Max ROWID of outbound (`is_from_me=1`) messages in the chat with the
/// given `chat_guid` (matched against `chat.guid` — BB's canonical form,
/// e.g. `iMessage;-;+15551234567`). Returns 0 if the chat is not yet in
/// chat.db. Used as a pre-POST cursor for the attachment verify-via-chat.db
/// workaround around BB v1.9.9's HTTP-hang bug.
pub fn max_outbound_rowid_for_chat(
    chat_db_path: &Path,
    chat_guid: &str,
) -> anyhow::Result<i64> {
    // Match on chat_identifier (service-agnostic) — see note on
    // outbound_attachment_exists_in_chat_since for why chat.guid doesn't
    // work here.
    let identifier = chat_guid.rsplit(';').next().unwrap_or(chat_guid);
    let conn = open_ro(chat_db_path)?;
    let max: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(m.ROWID), 0)
             FROM message m
             JOIN chat_message_join cmj ON cmj.message_id = m.ROWID
             JOIN chat c ON c.ROWID = cmj.chat_id
             WHERE c.chat_identifier = ?1 AND m.is_from_me = 1",
            [identifier],
            |row| row.get(0),
        )
        .unwrap_or(0);
    Ok(max)
}

/// True if chat.db contains an outbound message with an attachment in the
/// chat identified by `chat_guid` whose ROWID is strictly greater than
/// `since_rowid`. This is the post-timeout verification for BB v1.9.9's
/// attachment-hang bug — if BB successfully dispatched the send but
/// failed to close the HTTP response, the row still lands here.
pub fn outbound_attachment_exists_in_chat_since(
    chat_db_path: &Path,
    chat_guid: &str,
    since_rowid: i64,
) -> anyhow::Result<bool> {
    // chat.db wraps the service differently than the outbound guid Bridge
    // sends (e.g. Bridge POSTs `iMessage;-;+1...` but the row can land
    // under `any;-;+1...` or `SMS;-;+1...` depending on the thread). Match
    // on chat.chat_identifier (service-agnostic) by extracting the part
    // after the final `;` from the input guid.
    let identifier = chat_guid.rsplit(';').next().unwrap_or(chat_guid);
    let conn = open_ro(chat_db_path)?;
    let found: Option<i64> = conn
        .query_row(
            "SELECT m.ROWID
             FROM message m
             JOIN chat_message_join cmj ON cmj.message_id = m.ROWID
             JOIN chat c ON c.ROWID = cmj.chat_id
             JOIN message_attachment_join maj ON maj.message_id = m.ROWID
             WHERE c.chat_identifier = ?1
               AND m.is_from_me = 1
               AND m.ROWID > ?2
             LIMIT 1",
            rusqlite::params![identifier, since_rowid],
            |row| row.get(0),
        )
        .optional()?;
    Ok(found.is_some())
}

/// True if chat.db contains any outbound message in the chat identified
/// by `chat_guid` whose ROWID is strictly greater than `since_rowid`.
/// Generalized sibling of `outbound_attachment_exists_in_chat_since`: the
/// same post-timeout verification pattern, but not constrained to rows
/// with attachments. Used by the `/send` reply/effect path when BB
/// v1.9.9's `/message/text` times out — if the row landed regardless, the
/// send succeeded and Bridge should report success rather than surface
/// the timeout.
pub fn outbound_text_exists_in_chat_since(
    chat_db_path: &Path,
    chat_guid: &str,
    since_rowid: i64,
) -> anyhow::Result<bool> {
    let identifier = chat_guid.rsplit(';').next().unwrap_or(chat_guid);
    let conn = open_ro(chat_db_path)?;
    let found: Option<i64> = conn
        .query_row(
            "SELECT m.ROWID
             FROM message m
             JOIN chat_message_join cmj ON cmj.message_id = m.ROWID
             JOIN chat c ON c.ROWID = cmj.chat_id
             WHERE c.chat_identifier = ?1
               AND m.is_from_me = 1
               AND m.ROWID > ?2
             LIMIT 1",
            rusqlite::params![identifier, since_rowid],
            |row| row.get(0),
        )
        .optional()?;
    Ok(found.is_some())
}

/// Get the current max values of the three update-driven Apple timestamps
/// so a fresh-state process doesn't replay historic read receipts / edits /
/// unsends on startup.
pub fn get_max_update_timestamps(chat_db_path: &Path) -> anyhow::Result<(i64, i64, i64)> {
    let conn = open_ro(chat_db_path)?;
    let read: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(date_read), 0) FROM message WHERE is_from_me = 1",
            [],
            |row| row.get(0),
        )
        .unwrap_or(0);
    // date_edited and date_retracted were added in iOS 16; missing columns
    // fail the query, so probe defensively.
    let edited = max_optional_column(&conn, "date_edited").unwrap_or(0);
    let retracted = max_optional_column(&conn, "date_retracted").unwrap_or(0);
    Ok((read, edited, retracted))
}

fn max_optional_column(conn: &Connection, col: &str) -> Option<i64> {
    let sql = format!("SELECT COALESCE(MAX({}), 0) FROM message", col);
    conn.query_row(&sql, [], |row| row.get::<_, i64>(0))
        .optional()
        .ok()
        .flatten()
}

fn open_ro(path: &Path) -> rusqlite::Result<Connection> {
    Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
}

/// Cursor state that `poll_events` advances across calls. Lives inside
/// `State` in `state.rs`; reproduced here as a plain struct so the watcher
/// doesn't depend on the state-persistence layer.
#[derive(Debug, Clone, Copy)]
pub struct PollCursor {
    pub last_seen_rowid: i64,
    pub last_seen_date_read: i64,
    pub last_seen_date_edited: i64,
    pub last_seen_date_retracted: i64,
}

/// Whether the chat.db schema supports the update-column fields used by
/// edit/unsent detection. Cached after the first probe so we don't repay
/// the cost every poll.
fn schema_supports_edit_unsent(conn: &Connection) -> (bool, bool) {
    let edited_ok = conn
        .query_row(
            "SELECT 1 FROM pragma_table_info('message') WHERE name = 'date_edited'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .optional()
        .ok()
        .flatten()
        .is_some();
    let retracted_ok = conn
        .query_row(
            "SELECT 1 FROM pragma_table_info('message') WHERE name = 'date_retracted'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .optional()
        .ok()
        .flatten()
        .is_some();
    (edited_ok, retracted_ok)
}

fn schema_has_column(conn: &Connection, col: &str) -> bool {
    conn.query_row(
        "SELECT 1 FROM pragma_table_info('message') WHERE name = ?1",
        [col],
        |row| row.get::<_, i64>(0),
    )
    .optional()
    .ok()
    .flatten()
    .is_some()
}

/// Primary entry point — returns all events that have occurred since the
/// previous poll cursor. The returned cursor should be persisted after each
/// poll (on success).
pub fn poll_events(
    chat_db_path: &Path,
    cursor: PollCursor,
    phone_filter: Option<&str>,
) -> anyhow::Result<(Vec<InboundEvent>, PollCursor)> {
    let conn = open_ro(chat_db_path)?;
    let mut next = cursor;
    let mut events: Vec<InboundEvent> = Vec::new();

    // New rows — inbound (is_from_me=0). Covers Message, Tapback, Attachment,
    // reply_to, and effect. We pick up all the new-row events here.
    let (new_events, max_rowid) = collect_new_rows(&conn, cursor.last_seen_rowid, phone_filter)?;
    if max_rowid > next.last_seen_rowid {
        next.last_seen_rowid = max_rowid;
    }
    events.extend(new_events);

    // Column-update events: read receipts (is_from_me=1, date_read increments)
    let (receipts, max_read) = collect_read_receipts(&conn, cursor.last_seen_date_read, phone_filter)?;
    if max_read > next.last_seen_date_read {
        next.last_seen_date_read = max_read;
    }
    events.extend(receipts.into_iter().map(InboundEvent::ReadReceipt));

    // Edits (is_from_me=0, date_edited increments on previously-seen rows)
    let (has_edited, has_retracted) = schema_supports_edit_unsent(&conn);
    if has_edited {
        let (edits, max_edited) = collect_edits(
            &conn,
            cursor.last_seen_date_edited,
            cursor.last_seen_rowid,
            phone_filter,
        )?;
        if max_edited > next.last_seen_date_edited {
            next.last_seen_date_edited = max_edited;
        }
        events.extend(edits.into_iter().map(InboundEvent::Edited));
    }

    // Unsends (is_from_me=0, date_retracted increments on previously-seen rows)
    if has_retracted {
        let (unsents, max_retracted) = collect_unsents(
            &conn,
            cursor.last_seen_date_retracted,
            cursor.last_seen_rowid,
            phone_filter,
        )?;
        if max_retracted > next.last_seen_date_retracted {
            next.last_seen_date_retracted = max_retracted;
        }
        events.extend(unsents.into_iter().map(InboundEvent::Unsent));
    }

    if !events.is_empty() {
        info!(count = events.len(), "Detected new chat.db events");
    }

    Ok((events, next))
}

/// Collect events triggered by a new `message` row (ROWID > cursor,
/// is_from_me=0). Decides per row whether the event is a Tapback,
/// Attachment, or plain Message (with optional reply_to/effect).
fn collect_new_rows(
    conn: &Connection,
    since_rowid: i64,
    phone_filter: Option<&str>,
) -> anyhow::Result<(Vec<InboundEvent>, i64)> {
    let has_thread_originator = schema_has_column(conn, "thread_originator_guid");
    let has_effect = schema_has_column(conn, "expressive_send_style_id");
    let has_balloon = schema_has_column(conn, "balloon_bundle_id");
    let has_associated = schema_has_column(conn, "associated_message_type");
    let has_thread_part = schema_has_column(conn, "thread_originator_part");

    let thread_originator_sel = if has_thread_originator {
        "m.thread_originator_guid"
    } else {
        "NULL as thread_originator_guid"
    };
    let thread_part_sel = if has_thread_part {
        "m.thread_originator_part"
    } else {
        "NULL as thread_originator_part"
    };
    let effect_sel = if has_effect {
        "m.expressive_send_style_id"
    } else {
        "NULL as expressive_send_style_id"
    };
    let balloon_sel = if has_balloon {
        "m.balloon_bundle_id"
    } else {
        "NULL as balloon_bundle_id"
    };
    let associated_type_sel = if has_associated {
        "COALESCE(m.associated_message_type, 0)"
    } else {
        "0"
    };
    let associated_guid_sel = if has_associated {
        "m.associated_message_guid"
    } else {
        "NULL as associated_message_guid"
    };

    let sql = format!(
        "SELECT m.ROWID, m.guid, m.text, m.attributedBody, m.date, m.is_from_me,
                m.cache_roomnames, h.id as phone_number,
                COALESCE(m.service, '') as service,
                {assoc_type} as associated_message_type,
                {assoc_guid},
                {thread_guid},
                {thread_part},
                {effect_style},
                {balloon_bundle}
         FROM message m
         LEFT JOIN handle h ON m.handle_id = h.ROWID
         WHERE m.ROWID > ?1
           AND m.is_from_me = 0
         ORDER BY m.ROWID ASC",
        assoc_type = associated_type_sel,
        assoc_guid = associated_guid_sel,
        thread_guid = thread_originator_sel,
        thread_part = thread_part_sel,
        effect_style = effect_sel,
        balloon_bundle = balloon_sel,
    );

    let mut stmt = conn.prepare(&sql)?;

    // Collect raw row data first; we may need to issue a follow-up query per
    // row for attachments (joins are expensive in SQLite with LEFT JOINs on
    // one-to-many). Cache the join into a single batch query below.
    struct RawRow {
        rowid: i64,
        text: Option<String>,
        attributed_body: Option<Vec<u8>>,
        date: i64,
        cache_roomnames: Option<String>,
        phone_number: Option<String>,
        service: String,
        associated_type: i64,
        associated_guid: Option<String>,
        thread_guid: Option<String>,
        thread_part: Option<String>,
        effect_style: Option<String>,
        balloon_bundle: Option<String>,
    }

    let rows = stmt.query_map([since_rowid], |row| {
        Ok(RawRow {
            rowid: row.get(0)?,
            text: row.get(2)?,
            attributed_body: row.get(3)?,
            date: row.get(4)?,
            cache_roomnames: row.get(6)?,
            phone_number: row.get(7)?,
            service: row.get(8)?,
            associated_type: row.get(9)?,
            associated_guid: row.get(10)?,
            thread_guid: row.get(11)?,
            thread_part: row.get(12)?,
            effect_style: row.get(13)?,
            balloon_bundle: row.get(14)?,
        })
    })?;

    let mut out: Vec<InboundEvent> = Vec::new();
    let mut max_rowid = since_rowid;
    // Batch attachment lookups: (rowid → Vec<AttachmentInfo>) built on demand.
    // One query per attachment rowid is cheap (indexed PK); we only fetch for
    // rows that look like they have attachments (detected via presence of a
    // join row). Keep it simple: run the join once across all candidate
    // rowids before deciding which rows are attachments.

    // Materialize rows first; we need their rowids to batch-join attachments.
    let materialized: Vec<RawRow> = rows.collect::<Result<_, _>>()?;
    if materialized.is_empty() {
        return Ok((out, max_rowid));
    }

    // Batch attachment join in one query.
    let candidate_rowids: Vec<i64> = materialized.iter().map(|r| r.rowid).collect();
    let attachments_by_rowid = fetch_attachments_bulk(conn, &candidate_rowids)?;

    for r in materialized {
        if r.rowid > max_rowid {
            max_rowid = r.rowid;
        }

        // Skip group chats — inbound forwarding is 1:1 only.
        if r.cache_roomnames.is_some() {
            debug!(rowid = r.rowid, "Skipping group chat message");
            continue;
        }

        let raw_phone = match r.phone_number.filter(|p| !p.is_empty()) {
            Some(p) => p,
            None => {
                debug!(rowid = r.rowid, "Skipping message with no phone number");
                continue;
            }
        };
        let normalized = normalize_phone(&raw_phone);

        if let Some(filter) = phone_filter {
            if normalized != filter {
                debug!(
                    rowid = r.rowid,
                    phone = %normalized,
                    "Skipping: doesn't match filter"
                );
                continue;
            }
        }

        let timestamp_unix = apple_ts_to_unix(r.date);
        let is_imessage = r.service.to_lowercase().contains("imessage");

        // Branch 1: tapback
        if let Some((reaction, action)) = decode_tapback(r.associated_type) {
            let target = match r.associated_guid {
                Some(g) if !g.is_empty() => strip_associated_prefix(&g).to_string(),
                _ => {
                    debug!(
                        rowid = r.rowid,
                        "Tapback row missing associated_message_guid"
                    );
                    continue;
                }
            };
            out.push(InboundEvent::Tapback(InboundTapback {
                rowid: r.rowid,
                phone: normalized,
                reaction: reaction.to_string(),
                action: action.to_string(),
                target_message_id: target,
            }));
            continue;
        }

        // Branch 2: attachment
        if let Some(atts) = attachments_by_rowid.get(&r.rowid) {
            if !atts.is_empty() {
                // Caption text (optional); fall back to attributedBody best-effort.
                let caption = extract_text(&r.text, r.attributed_body.as_deref()).unwrap_or_default();
                out.push(InboundEvent::Attachment(InboundAttachment {
                    rowid: r.rowid,
                    phone: normalized,
                    text: caption,
                    attachments: atts.clone(),
                }));
                continue;
            }
        }

        // Branch 3: plain Message (possibly with reply_to and/or effect)
        let text = match extract_text(&r.text, r.attributed_body.as_deref()) {
            Some(t) => t,
            None => {
                debug!(rowid = r.rowid, "Message has no text content (media-only?)");
                continue;
            }
        };

        let reply_to = r
            .thread_guid
            .filter(|g| !g.is_empty())
            .map(|g| ReplyTo {
                message_id: strip_associated_prefix(&g).to_string(),
                thread_originator_part: r.thread_part.filter(|p| !p.is_empty()),
            });

        let effect = build_effect(r.effect_style.as_deref(), r.balloon_bundle.as_deref());

        out.push(InboundEvent::Message(InboundMessage {
            rowid: r.rowid,
            phone: normalized,
            text,
            timestamp_unix,
            is_imessage,
            reply_to,
            effect,
        }));
    }

    Ok((out, max_rowid))
}

fn extract_text(direct: &Option<String>, attributed: Option<&[u8]>) -> Option<String> {
    if let Some(ref t) = direct {
        let trimmed = t.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if let Some(blob) = attributed {
        if let Some(t) = extract_attributed_body(blob) {
            return Some(t);
        }
    }
    None
}

fn build_effect(expressive: Option<&str>, balloon: Option<&str>) -> Option<Effect> {
    if let Some(id) = expressive.filter(|s| !s.is_empty()) {
        return Some(Effect {
            kind: "expressive".to_string(),
            id: id.to_string(),
            label: label_for_effect_id(id).map(|s| s.to_string()),
        });
    }
    if let Some(id) = balloon.filter(|s| !s.is_empty()) {
        return Some(Effect {
            kind: "balloon".to_string(),
            id: id.to_string(),
            label: None,
        });
    }
    None
}

fn fetch_attachments_bulk(
    conn: &Connection,
    rowids: &[i64],
) -> rusqlite::Result<std::collections::HashMap<i64, Vec<AttachmentInfo>>> {
    use std::collections::HashMap;
    let mut out: HashMap<i64, Vec<AttachmentInfo>> = HashMap::new();
    if rowids.is_empty() {
        return Ok(out);
    }

    // PostgREST-style IN list. Binding a variadic set in rusqlite requires
    // assembling placeholders manually; rowids come from trusted source
    // (our own query above), so we inline them as integers.
    let placeholders: String = rowids
        .iter()
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .join(",");

    let sql = format!(
        "SELECT maj.message_id, a.filename, COALESCE(a.mime_type, '')
         FROM message_attachment_join maj
         JOIN attachment a ON a.ROWID = maj.attachment_id
         WHERE maj.message_id IN ({})",
        placeholders
    );

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map([], |row| {
        let mid: i64 = row.get(0)?;
        let filename: Option<String> = row.get(1)?;
        let mime: String = row.get(2)?;
        Ok((mid, filename, mime))
    })?;

    for row in rows {
        let (mid, filename, mime) = row?;
        let filename = match filename.filter(|s| !s.is_empty()) {
            Some(f) => f,
            None => continue,
        };
        let expanded = expand_tilde(&filename);
        let base = basename(&expanded);
        out.entry(mid).or_default().push(AttachmentInfo {
            mime_type: mime,
            path: expanded,
            filename: base,
        });
    }

    Ok(out)
}

/// Read receipts: outbound messages (is_from_me=1) whose `date_read` has
/// crossed the cursor. The *contact* in the event is the recipient of the
/// original outbound (handle.id on the outgoing row).
fn collect_read_receipts(
    conn: &Connection,
    since_date_read: i64,
    phone_filter: Option<&str>,
) -> anyhow::Result<(Vec<InboundReadReceipt>, i64)> {
    let mut stmt = conn.prepare(
        "SELECT m.ROWID, m.guid, m.date_read, h.id as phone_number
         FROM message m
         LEFT JOIN handle h ON m.handle_id = h.ROWID
         WHERE m.is_from_me = 1
           AND m.date_read > ?1
           AND (m.cache_roomnames IS NULL)
         ORDER BY m.date_read ASC",
    )?;

    let mut max = since_date_read;
    let rows = stmt.query_map([since_date_read], |row| {
        let rowid: i64 = row.get(0)?;
        let guid: Option<String> = row.get(1)?;
        let date_read: i64 = row.get(2)?;
        let phone_number: Option<String> = row.get(3)?;
        Ok((rowid, guid, date_read, phone_number))
    })?;

    let mut out = Vec::new();
    for row in rows {
        let (rowid, guid, date_read, phone_number) = row?;
        if date_read > max {
            max = date_read;
        }
        let raw_phone = match phone_number.filter(|p| !p.is_empty()) {
            Some(p) => p,
            None => continue,
        };
        let normalized = normalize_phone(&raw_phone);
        if let Some(f) = phone_filter {
            if normalized != f {
                continue;
            }
        }
        let target = match guid.filter(|g| !g.is_empty()) {
            Some(g) => g,
            None => continue,
        };
        out.push(InboundReadReceipt {
            rowid,
            phone: normalized,
            target_message_id: target,
        });
    }
    Ok((out, max))
}

fn collect_edits(
    conn: &Connection,
    since_date_edited: i64,
    max_seen_rowid: i64,
    phone_filter: Option<&str>,
) -> anyhow::Result<(Vec<InboundEdited>, i64)> {
    // Only edits on inbound messages that we've already surfaced (ROWID has
    // been emitted in a prior poll). Newly-seen rows already reflect the
    // latest text — no "edited" event needed on first sighting.
    let mut stmt = conn.prepare(
        "SELECT m.ROWID, m.guid, m.date_edited, m.text, m.attributedBody, h.id as phone_number
         FROM message m
         LEFT JOIN handle h ON m.handle_id = h.ROWID
         WHERE m.is_from_me = 0
           AND m.date_edited > ?1
           AND m.ROWID <= ?2
           AND (m.cache_roomnames IS NULL)
         ORDER BY m.date_edited ASC",
    )?;

    let mut max = since_date_edited;
    let rows = stmt.query_map([since_date_edited, max_seen_rowid], |row| {
        let rowid: i64 = row.get(0)?;
        let guid: Option<String> = row.get(1)?;
        let date_edited: i64 = row.get(2)?;
        let text: Option<String> = row.get(3)?;
        let body: Option<Vec<u8>> = row.get(4)?;
        let phone_number: Option<String> = row.get(5)?;
        Ok((rowid, guid, date_edited, text, body, phone_number))
    })?;

    let mut out = Vec::new();
    for row in rows {
        let (rowid, guid, date_edited, text, body, phone_number) = row?;
        if date_edited > max {
            max = date_edited;
        }
        let raw_phone = match phone_number.filter(|p| !p.is_empty()) {
            Some(p) => p,
            None => continue,
        };
        let normalized = normalize_phone(&raw_phone);
        if let Some(f) = phone_filter {
            if normalized != f {
                continue;
            }
        }
        let target = match guid.filter(|g| !g.is_empty()) {
            Some(g) => g,
            None => continue,
        };
        let new_text = extract_text(&text, body.as_deref()).unwrap_or_default();
        out.push(InboundEdited {
            rowid,
            phone: normalized,
            target_message_id: target,
            new_text,
        });
    }
    Ok((out, max))
}

fn collect_unsents(
    conn: &Connection,
    since_date_retracted: i64,
    max_seen_rowid: i64,
    phone_filter: Option<&str>,
) -> anyhow::Result<(Vec<InboundUnsent>, i64)> {
    let mut stmt = conn.prepare(
        "SELECT m.ROWID, m.guid, m.date_retracted, h.id as phone_number
         FROM message m
         LEFT JOIN handle h ON m.handle_id = h.ROWID
         WHERE m.is_from_me = 0
           AND m.date_retracted > ?1
           AND m.ROWID <= ?2
           AND (m.cache_roomnames IS NULL)
         ORDER BY m.date_retracted ASC",
    )?;

    let mut max = since_date_retracted;
    let rows = stmt.query_map([since_date_retracted, max_seen_rowid], |row| {
        let rowid: i64 = row.get(0)?;
        let guid: Option<String> = row.get(1)?;
        let date_retracted: i64 = row.get(2)?;
        let phone_number: Option<String> = row.get(3)?;
        Ok((rowid, guid, date_retracted, phone_number))
    })?;

    let mut out = Vec::new();
    for row in rows {
        let (rowid, guid, date_retracted, phone_number) = row?;
        if date_retracted > max {
            max = date_retracted;
        }
        let raw_phone = match phone_number.filter(|p| !p.is_empty()) {
            Some(p) => p,
            None => continue,
        };
        let normalized = normalize_phone(&raw_phone);
        if let Some(f) = phone_filter {
            if normalized != f {
                continue;
            }
        }
        let target = match guid.filter(|g| !g.is_empty()) {
            Some(g) => g,
            None => continue,
        };
        out.push(InboundUnsent {
            rowid,
            phone: normalized,
            target_message_id: target,
        });
    }
    Ok((out, max))
}

/// Poll chat.db and update degraded state + observability. On failure sets
/// `CHAT_DB_UNREADABLE`; on success clears that reason if it was set.
pub fn poll_and_record(
    chat_db_path: &Path,
    cursor: PollCursor,
    phone_filter: Option<&str>,
    degraded: &DegradedState,
    observed: &ObservedState,
) -> anyhow::Result<(Vec<InboundEvent>, PollCursor)> {
    match poll_events(chat_db_path, cursor, phone_filter) {
        Ok((events, next)) => {
            observed.record_chat_db_poll(true);
            if degraded.current().as_deref() == Some(CHAT_DB_UNREADABLE) {
                degraded.clear();
            }
            Ok((events, next))
        }
        Err(e) => {
            observed.record_chat_db_poll(false);
            degraded.set(CHAT_DB_UNREADABLE);
            Err(e)
        }
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    //! Fixture helpers shared between watcher.rs unit tests and webhook.rs
    //! integration tests. Each helper creates an in-memory(-ish) chat.db
    //! replica with only the columns the watcher actually reads.

    use super::*;
    use rusqlite::params;
    use std::path::PathBuf;

    pub fn create_chatdb_schema(conn: &Connection) {
        conn.execute_batch(
            "CREATE TABLE handle (
                ROWID INTEGER PRIMARY KEY,
                id TEXT
            );
             CREATE TABLE message (
                ROWID INTEGER PRIMARY KEY,
                guid TEXT,
                text TEXT,
                attributedBody BLOB,
                date INTEGER,
                date_read INTEGER DEFAULT 0,
                date_edited INTEGER DEFAULT 0,
                date_retracted INTEGER DEFAULT 0,
                is_from_me INTEGER,
                cache_roomnames TEXT,
                handle_id INTEGER,
                service TEXT,
                associated_message_type INTEGER DEFAULT 0,
                associated_message_guid TEXT,
                thread_originator_guid TEXT,
                thread_originator_part TEXT,
                expressive_send_style_id TEXT,
                balloon_bundle_id TEXT
            );
             CREATE TABLE attachment (
                ROWID INTEGER PRIMARY KEY,
                filename TEXT,
                mime_type TEXT
            );
             CREATE TABLE message_attachment_join (
                message_id INTEGER,
                attachment_id INTEGER
            );
             CREATE TABLE chat (
                ROWID INTEGER PRIMARY KEY,
                guid TEXT,
                chat_identifier TEXT,
                style INTEGER
            );
             CREATE TABLE chat_message_join (
                chat_id INTEGER,
                message_id INTEGER
            );
             CREATE TABLE chat_handle_join (
                chat_id INTEGER,
                handle_id INTEGER
            );",
        )
        .unwrap();
    }

    pub fn insert_chat(conn: &Connection, rowid: i64, guid: &str, chat_identifier: &str) {
        conn.execute(
            "INSERT INTO chat (ROWID, guid, chat_identifier, style) VALUES (?1, ?2, ?3, 45)",
            params![rowid, guid, chat_identifier],
        )
        .unwrap();
    }

    pub fn join_chat_message(conn: &Connection, chat_id: i64, message_id: i64) {
        conn.execute(
            "INSERT INTO chat_message_join (chat_id, message_id) VALUES (?1, ?2)",
            params![chat_id, message_id],
        )
        .unwrap();
    }

    pub fn insert_attachment_for_message(
        conn: &Connection,
        attachment_rowid: i64,
        message_id: i64,
        filename: &str,
        mime: &str,
    ) {
        conn.execute(
            "INSERT INTO attachment (ROWID, filename, mime_type) VALUES (?1, ?2, ?3)",
            params![attachment_rowid, filename, mime],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (?1, ?2)",
            params![message_id, attachment_rowid],
        )
        .unwrap();
    }

    pub fn insert_handle(conn: &Connection, rowid: i64, phone: &str) {
        conn.execute(
            "INSERT INTO handle (ROWID, id) VALUES (?1, ?2)",
            params![rowid, phone],
        )
        .unwrap();
    }

    #[allow(clippy::too_many_arguments)]
    pub fn insert_message(
        conn: &Connection,
        rowid: i64,
        guid: &str,
        text: Option<&str>,
        date: i64,
        is_from_me: i64,
        handle_id: i64,
        service: &str,
    ) {
        conn.execute(
            "INSERT INTO message (ROWID, guid, text, date, is_from_me, handle_id, service)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![rowid, guid, text, date, is_from_me, handle_id, service],
        )
        .unwrap();
    }

    pub fn set_effect(conn: &Connection, rowid: i64, expressive: Option<&str>, balloon: Option<&str>) {
        conn.execute(
            "UPDATE message SET expressive_send_style_id = ?1, balloon_bundle_id = ?2 WHERE ROWID = ?3",
            params![expressive, balloon, rowid],
        )
        .unwrap();
    }

    pub fn set_reply(conn: &Connection, rowid: i64, thread_guid: &str, part: Option<&str>) {
        conn.execute(
            "UPDATE message SET thread_originator_guid = ?1, thread_originator_part = ?2 WHERE ROWID = ?3",
            params![thread_guid, part, rowid],
        )
        .unwrap();
    }

    pub fn set_associated(conn: &Connection, rowid: i64, associated_type: i64, associated_guid: &str) {
        conn.execute(
            "UPDATE message SET associated_message_type = ?1, associated_message_guid = ?2 WHERE ROWID = ?3",
            params![associated_type, associated_guid, rowid],
        )
        .unwrap();
    }

    pub fn set_date_read(conn: &Connection, rowid: i64, date_read: i64) {
        conn.execute(
            "UPDATE message SET date_read = ?1 WHERE ROWID = ?2",
            params![date_read, rowid],
        )
        .unwrap();
    }

    pub fn set_date_edited(conn: &Connection, rowid: i64, date_edited: i64, new_text: &str) {
        conn.execute(
            "UPDATE message SET date_edited = ?1, text = ?2 WHERE ROWID = ?3",
            params![date_edited, new_text, rowid],
        )
        .unwrap();
    }

    pub fn set_date_retracted(conn: &Connection, rowid: i64, date_retracted: i64) {
        conn.execute(
            "UPDATE message SET date_retracted = ?1 WHERE ROWID = ?2",
            params![date_retracted, rowid],
        )
        .unwrap();
    }

    pub fn attach(conn: &Connection, attachment_rowid: i64, filename: &str, mime: &str) {
        conn.execute(
            "INSERT INTO attachment (ROWID, filename, mime_type) VALUES (?1, ?2, ?3)",
            params![attachment_rowid, filename, mime],
        )
        .unwrap();
    }

    pub fn link_attachment(conn: &Connection, message_rowid: i64, attachment_rowid: i64) {
        conn.execute(
            "INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (?1, ?2)",
            params![message_rowid, attachment_rowid],
        )
        .unwrap();
    }

    pub fn new_cursor() -> PollCursor {
        PollCursor {
            last_seen_rowid: 0,
            last_seen_date_read: 0,
            last_seen_date_edited: 0,
            last_seen_date_retracted: 0,
        }
    }

    pub fn build_fixture_db() -> (tempfile::NamedTempFile, PathBuf) {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_path_buf();
        let conn = Connection::open(&path).unwrap();
        create_chatdb_schema(&conn);
        insert_handle(&conn, 1, "+15551234567");
        drop(conn);
        (tmp, path)
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;
    use rusqlite::Connection;
    use std::sync::Arc;

    #[test]
    fn plain_message_has_no_reply_or_effect() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_message(&conn, 10, "guid-10", Some("hello"), 700_000_000_000_000_000, 0, 1, "iMessage");
        drop(conn);

        let (events, cursor) = poll_events(&path, new_cursor(), None).unwrap();
        assert_eq!(events.len(), 1);
        match &events[0] {
            InboundEvent::Message(m) => {
                assert_eq!(m.phone, "+15551234567");
                assert_eq!(m.text, "hello");
                assert!(m.reply_to.is_none());
                assert!(m.effect.is_none());
                assert!(m.is_imessage);
            }
            other => panic!("expected Message, got {:?}", other),
        }
        assert_eq!(cursor.last_seen_rowid, 10);
    }

    #[test]
    fn tapback_detected_with_loved_added() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        // The tapback is a distinct message row with associated_message_type=2000.
        insert_message(&conn, 11, "guid-tapback", Some("Loved \"hi\""), 1, 0, 1, "iMessage");
        set_associated(&conn, 11, 2000, "p:0/ORIG-GUID-ABCDEF");
        drop(conn);

        let (events, _) = poll_events(&path, new_cursor(), None).unwrap();
        assert_eq!(events.len(), 1);
        match &events[0] {
            InboundEvent::Tapback(t) => {
                assert_eq!(t.reaction, "loved");
                assert_eq!(t.action, "added");
                assert_eq!(t.target_message_id, "ORIG-GUID-ABCDEF");
            }
            other => panic!("expected Tapback, got {:?}", other),
        }
    }

    #[test]
    fn tapback_removed_via_3001() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_message(&conn, 12, "guid-untap", Some(""), 1, 0, 1, "iMessage");
        set_associated(&conn, 12, 3001, "bp:TARGET");
        drop(conn);

        let (events, _) = poll_events(&path, new_cursor(), None).unwrap();
        assert_eq!(events.len(), 1);
        match &events[0] {
            InboundEvent::Tapback(t) => {
                assert_eq!(t.reaction, "liked");
                assert_eq!(t.action, "removed");
                assert_eq!(t.target_message_id, "TARGET");
            }
            other => panic!("expected Tapback, got {:?}", other),
        }
    }

    #[test]
    fn attachment_event_emits_with_caption() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_message(&conn, 13, "guid-att", Some("check it"), 1, 0, 1, "iMessage");
        attach(&conn, 50, "/tmp/IMG_1234.jpg", "image/jpeg");
        link_attachment(&conn, 13, 50);
        drop(conn);

        let (events, _) = poll_events(&path, new_cursor(), None).unwrap();
        assert_eq!(events.len(), 1);
        match &events[0] {
            InboundEvent::Attachment(a) => {
                assert_eq!(a.text, "check it");
                assert_eq!(a.attachments.len(), 1);
                assert_eq!(a.attachments[0].mime_type, "image/jpeg");
                assert_eq!(a.attachments[0].path, "/tmp/IMG_1234.jpg");
                assert_eq!(a.attachments[0].filename, "IMG_1234.jpg");
            }
            other => panic!("expected Attachment, got {:?}", other),
        }
    }

    #[test]
    fn attachment_expands_tilde() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_message(&conn, 14, "guid-tilde", Some(""), 1, 0, 1, "iMessage");
        attach(&conn, 51, "~/Library/Messages/Attachments/x/IMG.jpg", "image/jpeg");
        link_attachment(&conn, 14, 51);
        drop(conn);

        let (events, _) = poll_events(&path, new_cursor(), None).unwrap();
        assert_eq!(events.len(), 1);
        if let InboundEvent::Attachment(a) = &events[0] {
            assert!(
                a.attachments[0].path.starts_with('/'),
                "tilde should be expanded to absolute path, got {}",
                a.attachments[0].path
            );
            assert_eq!(a.attachments[0].filename, "IMG.jpg");
        } else {
            panic!("expected Attachment");
        }
    }

    #[test]
    fn reply_message_carries_reply_to() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_message(&conn, 15, "guid-reply", Some("yeah agreed"), 1, 0, 1, "iMessage");
        set_reply(&conn, 15, "ORIGINATOR-GUID", Some("0:0:0"));
        drop(conn);

        let (events, _) = poll_events(&path, new_cursor(), None).unwrap();
        assert_eq!(events.len(), 1);
        if let InboundEvent::Message(m) = &events[0] {
            let r = m.reply_to.as_ref().expect("reply_to set");
            assert_eq!(r.message_id, "ORIGINATOR-GUID");
            assert_eq!(r.thread_originator_part.as_deref(), Some("0:0:0"));
            assert!(m.effect.is_none());
        } else {
            panic!("expected Message");
        }
    }

    #[test]
    fn effect_expressive_parses_with_label() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_message(&conn, 16, "guid-fx", Some("happy birthday!!"), 1, 0, 1, "iMessage");
        set_effect(
            &conn,
            16,
            Some("com.apple.messages.effect.CKConfettiEffect"),
            None,
        );
        drop(conn);

        let (events, _) = poll_events(&path, new_cursor(), None).unwrap();
        if let InboundEvent::Message(m) = &events[0] {
            let e = m.effect.as_ref().expect("effect set");
            assert_eq!(e.kind, "expressive");
            assert_eq!(e.id, "com.apple.messages.effect.CKConfettiEffect");
            assert_eq!(e.label.as_deref(), Some("confetti"));
        } else {
            panic!("expected Message");
        }
    }

    #[test]
    fn effect_unknown_id_still_emitted_with_null_label() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_message(&conn, 17, "guid-fx2", Some("what"), 1, 0, 1, "iMessage");
        set_effect(&conn, 17, Some("com.apple.messages.effect.CKBogusEffect"), None);
        drop(conn);

        let (events, _) = poll_events(&path, new_cursor(), None).unwrap();
        if let InboundEvent::Message(m) = &events[0] {
            let e = m.effect.as_ref().unwrap();
            assert_eq!(e.id, "com.apple.messages.effect.CKBogusEffect");
            assert!(e.label.is_none(), "unknown id → label: None");
        } else {
            panic!("expected Message");
        }
    }

    #[test]
    fn effect_balloon_bundle_has_kind_balloon_and_null_label() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_message(&conn, 18, "guid-balloon", Some("$5"), 1, 0, 1, "iMessage");
        set_effect(&conn, 18, None, Some("com.apple.messages.MSMessageExtensionBalloonPlugin:ABC:com.apple.Stickers"));
        drop(conn);

        let (events, _) = poll_events(&path, new_cursor(), None).unwrap();
        if let InboundEvent::Message(m) = &events[0] {
            let e = m.effect.as_ref().unwrap();
            assert_eq!(e.kind, "balloon");
            assert!(e.label.is_none(), "balloon bundle IDs are not normalized");
        } else {
            panic!("expected Message");
        }
    }

    #[test]
    fn read_receipt_detected_on_outgoing_row_with_date_read() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        // Outgoing message, then set date_read on it.
        insert_message(&conn, 20, "guid-out", Some("my sent msg"), 1, 1, 1, "iMessage");
        set_date_read(&conn, 20, 900_000_000_000_000_000);
        drop(conn);

        let (events, cursor) = poll_events(&path, new_cursor(), None).unwrap();
        // The outgoing row doesn't show up as Message (is_from_me=1 filtered
        // out of new-row collector) but *does* emit a ReadReceipt.
        let receipt = events
            .iter()
            .find(|e| matches!(e, InboundEvent::ReadReceipt(_)))
            .expect("read receipt present");
        if let InboundEvent::ReadReceipt(r) = receipt {
            assert_eq!(r.phone, "+15551234567");
            assert_eq!(r.target_message_id, "guid-out");
        }
        assert!(cursor.last_seen_date_read > 0);
    }

    #[test]
    fn edited_only_for_previously_seen_rows() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_message(&conn, 30, "guid-edit", Some("original"), 1, 0, 1, "iMessage");
        drop(conn);

        // First poll: original message picked up.
        let (events1, cursor1) = poll_events(&path, new_cursor(), None).unwrap();
        assert_eq!(events1.len(), 1);

        // Now edit the message.
        let conn = Connection::open(&path).unwrap();
        set_date_edited(&conn, 30, 800_000_000_000_000_000, "edited text");
        drop(conn);

        let (events2, cursor2) = poll_events(&path, cursor1, None).unwrap();
        assert_eq!(events2.len(), 1);
        if let InboundEvent::Edited(e) = &events2[0] {
            assert_eq!(e.target_message_id, "guid-edit");
            assert_eq!(e.new_text, "edited text");
        } else {
            panic!("expected Edited, got {:?}", events2[0]);
        }
        assert!(cursor2.last_seen_date_edited >= 800_000_000_000_000_000);
    }

    #[test]
    fn unsent_only_for_previously_seen_rows() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_message(&conn, 40, "guid-unsent", Some("oops"), 1, 0, 1, "iMessage");
        drop(conn);

        let (_events1, cursor1) = poll_events(&path, new_cursor(), None).unwrap();

        let conn = Connection::open(&path).unwrap();
        set_date_retracted(&conn, 40, 850_000_000_000_000_000);
        drop(conn);

        let (events2, _cursor2) = poll_events(&path, cursor1, None).unwrap();
        assert_eq!(events2.len(), 1);
        if let InboundEvent::Unsent(u) = &events2[0] {
            assert_eq!(u.target_message_id, "guid-unsent");
        } else {
            panic!("expected Unsent");
        }
    }

    #[test]
    fn phone_filter_applies_across_all_event_types() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_handle(&conn, 2, "+19998887777");
        // Message + tapback + attachment + reply + effect all on handle 1.
        // Another plain message on handle 2 — filter should drop it.
        insert_message(&conn, 60, "g60", Some("keep"), 1, 0, 1, "iMessage");
        insert_message(&conn, 61, "g61", Some("drop"), 2, 0, 2, "iMessage");
        drop(conn);

        let (events, _) = poll_events(&path, new_cursor(), Some("+15551234567")).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].phone(), "+15551234567");
    }

    #[test]
    fn group_chat_skipped() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_message(&conn, 70, "g70", Some("group msg"), 1, 0, 1, "iMessage");
        conn.execute(
            "UPDATE message SET cache_roomnames = 'chat123' WHERE ROWID = 70",
            [],
        )
        .unwrap();
        drop(conn);

        let (events, _) = poll_events(&path, new_cursor(), None).unwrap();
        assert!(events.is_empty());
    }

    #[test]
    fn poll_and_record_sets_degraded_when_chat_db_missing() {
        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(false));
        let bogus = Path::new("/nonexistent/chat.db");

        let result = poll_and_record(bogus, new_cursor(), None, &degraded, &observed);
        assert!(result.is_err());
        assert_eq!(degraded.current().as_deref(), Some(CHAT_DB_UNREADABLE));
        assert!(!*observed.chat_db_readable.read().unwrap());
    }

    #[test]
    fn poll_and_record_clears_degraded_on_recovery() {
        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(false));

        let bogus = Path::new("/nonexistent/chat.db");
        let _ = poll_and_record(bogus, new_cursor(), None, &degraded, &observed);
        assert_eq!(degraded.current().as_deref(), Some(CHAT_DB_UNREADABLE));

        let (_tmp, path) = build_fixture_db();
        let result = poll_and_record(&path, new_cursor(), None, &degraded, &observed);
        assert!(result.is_ok());
        assert_eq!(degraded.current(), None);
        assert!(*observed.chat_db_readable.read().unwrap());
    }

    #[test]
    fn poll_and_record_only_clears_its_own_reason() {
        use crate::degraded::SUPABASE_AUTH_REJECTED;
        let degraded = Arc::new(DegradedState::new());
        let observed = Arc::new(ObservedState::new(false));
        degraded.set(SUPABASE_AUTH_REJECTED);

        let (_tmp, path) = build_fixture_db();
        let _ = poll_and_record(&path, new_cursor(), None, &degraded, &observed);
        assert_eq!(degraded.current().as_deref(), Some(SUPABASE_AUTH_REJECTED));
    }

    #[test]
    fn strip_associated_prefix_removes_part() {
        assert_eq!(strip_associated_prefix("p:0/ABCDEF"), "ABCDEF");
        assert_eq!(strip_associated_prefix("bp:ABCDEF"), "ABCDEF");
        assert_eq!(strip_associated_prefix("ABCDEF"), "ABCDEF");
    }

    #[test]
    fn max_outbound_rowid_for_chat_returns_0_when_chat_absent() {
        let (_tmp, path) = build_fixture_db();
        let got = max_outbound_rowid_for_chat(&path, "iMessage;-;+15551234567").unwrap();
        assert_eq!(got, 0);
    }

    #[test]
    fn max_outbound_rowid_for_chat_returns_max_of_outbound_rows() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_chat(&conn, 1, "iMessage;-;+15551234567", "+15551234567");
        // Inbound message (is_from_me=0) in this chat — should be ignored.
        insert_message(&conn, 100, "g1", Some("hi"), 1, 0, 1, "iMessage");
        join_chat_message(&conn, 1, 100);
        // Outbound messages in this chat.
        insert_message(&conn, 200, "g2", Some("hello"), 1, 1, 1, "iMessage");
        join_chat_message(&conn, 1, 200);
        insert_message(&conn, 205, "g3", Some("hello2"), 1, 1, 1, "iMessage");
        join_chat_message(&conn, 1, 205);
        // Outbound in a different chat — must not leak across chats.
        insert_chat(&conn, 2, "iMessage;-;+19999999999", "+19999999999");
        insert_message(&conn, 300, "g4", Some("other"), 1, 1, 1, "iMessage");
        join_chat_message(&conn, 2, 300);
        drop(conn);

        let got = max_outbound_rowid_for_chat(&path, "iMessage;-;+15551234567").unwrap();
        assert_eq!(got, 205);
    }

    #[test]
    fn outbound_attachment_exists_since_finds_new_outbound_with_attachment() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_chat(&conn, 1, "iMessage;-;+15551234567", "+15551234567");
        // Pre-existing outbound message — rowid_before is captured after this.
        insert_message(&conn, 100, "pre", Some(""), 1, 1, 1, "iMessage");
        join_chat_message(&conn, 1, 100);
        // Simulate the attachment send: a new outbound row with an
        // attachment. ROWID > 100.
        insert_message(&conn, 110, "att-msg", Some(""), 2, 1, 1, "iMessage");
        join_chat_message(&conn, 1, 110);
        insert_attachment_for_message(&conn, 500, 110, "x.gif", "image/gif");
        drop(conn);

        assert!(outbound_attachment_exists_in_chat_since(
            &path,
            "iMessage;-;+15551234567",
            100,
        )
        .unwrap());
    }

    #[test]
    fn outbound_attachment_exists_since_ignores_inbound_and_other_chats() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_chat(&conn, 1, "iMessage;-;+15551234567", "+15551234567");
        // Inbound with attachment — must NOT count (is_from_me=0).
        insert_message(&conn, 110, "inbound", Some(""), 2, 0, 1, "iMessage");
        join_chat_message(&conn, 1, 110);
        insert_attachment_for_message(&conn, 500, 110, "x.gif", "image/gif");
        // Outbound with attachment in a different chat.
        insert_chat(&conn, 2, "iMessage;-;+19999999999", "+19999999999");
        insert_message(&conn, 120, "other-chat", Some(""), 2, 1, 1, "iMessage");
        join_chat_message(&conn, 2, 120);
        insert_attachment_for_message(&conn, 501, 120, "y.gif", "image/gif");
        drop(conn);

        assert!(!outbound_attachment_exists_in_chat_since(
            &path,
            "iMessage;-;+15551234567",
            0,
        )
        .unwrap());
    }

    #[test]
    fn outbound_attachment_exists_since_respects_rowid_cursor() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_chat(&conn, 1, "iMessage;-;+15551234567", "+15551234567");
        // Old outbound-with-attachment row — present before our send.
        insert_message(&conn, 100, "old", Some(""), 1, 1, 1, "iMessage");
        join_chat_message(&conn, 1, 100);
        insert_attachment_for_message(&conn, 500, 100, "old.gif", "image/gif");
        drop(conn);

        // With cursor=100, "since" excludes the existing row → no match.
        assert!(!outbound_attachment_exists_in_chat_since(
            &path,
            "iMessage;-;+15551234567",
            100,
        )
        .unwrap());
        // With cursor=0 it sees the old row.
        assert!(outbound_attachment_exists_in_chat_since(
            &path,
            "iMessage;-;+15551234567",
            0,
        )
        .unwrap());
    }

    #[test]
    fn outbound_text_exists_since_finds_new_outbound_without_attachment() {
        // Generalized helper: text-only outbound row (no attachment) must
        // be detected by the `/send` reply/effect hang-workaround.
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_chat(&conn, 1, "iMessage;-;+15551234567", "+15551234567");
        insert_message(&conn, 100, "pre", Some("before"), 1, 1, 1, "iMessage");
        join_chat_message(&conn, 1, 100);
        // Post-send outbound row, no attachment attached.
        insert_message(&conn, 110, "new", Some("after"), 2, 1, 1, "iMessage");
        join_chat_message(&conn, 1, 110);
        drop(conn);

        assert!(outbound_text_exists_in_chat_since(
            &path,
            "iMessage;-;+15551234567",
            100,
        )
        .unwrap());
    }

    #[test]
    fn outbound_text_exists_since_ignores_inbound_and_other_chats() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_chat(&conn, 1, "iMessage;-;+15551234567", "+15551234567");
        // Inbound (is_from_me=0) — must NOT count.
        insert_message(&conn, 110, "inbound", Some("hi"), 2, 0, 1, "iMessage");
        join_chat_message(&conn, 1, 110);
        // Outbound in a different chat — must NOT leak across chats.
        insert_chat(&conn, 2, "iMessage;-;+19999999999", "+19999999999");
        insert_message(&conn, 120, "other", Some("other"), 2, 1, 1, "iMessage");
        join_chat_message(&conn, 2, 120);
        drop(conn);

        assert!(!outbound_text_exists_in_chat_since(
            &path,
            "iMessage;-;+15551234567",
            0,
        )
        .unwrap());
    }

    #[test]
    fn outbound_text_exists_since_respects_rowid_cursor() {
        let (_tmp, path) = build_fixture_db();
        let conn = Connection::open(&path).unwrap();
        insert_chat(&conn, 1, "iMessage;-;+15551234567", "+15551234567");
        insert_message(&conn, 100, "old", Some("pre"), 1, 1, 1, "iMessage");
        join_chat_message(&conn, 1, 100);
        drop(conn);

        assert!(!outbound_text_exists_in_chat_since(
            &path,
            "iMessage;-;+15551234567",
            100,
        )
        .unwrap());
        assert!(outbound_text_exists_in_chat_since(
            &path,
            "iMessage;-;+15551234567",
            0,
        )
        .unwrap());
    }

    #[test]
    fn decode_tapback_maps_all_known_codes() {
        assert_eq!(decode_tapback(2000), Some(("loved", "added")));
        assert_eq!(decode_tapback(2001), Some(("liked", "added")));
        assert_eq!(decode_tapback(2002), Some(("disliked", "added")));
        assert_eq!(decode_tapback(2003), Some(("laughed", "added")));
        assert_eq!(decode_tapback(2004), Some(("emphasized", "added")));
        assert_eq!(decode_tapback(2005), Some(("questioned", "added")));
        assert_eq!(decode_tapback(3000), Some(("loved", "removed")));
        assert_eq!(decode_tapback(3005), Some(("questioned", "removed")));
        assert_eq!(decode_tapback(0), None);
        assert_eq!(decode_tapback(1999), None);
        assert_eq!(decode_tapback(4000), None);
    }
}
