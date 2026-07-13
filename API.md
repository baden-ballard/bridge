# Bridge HTTP API — v0.3.6

Reference for calling the Bridge HTTP API running on a Mac mini. Every endpoint here reflects what `src/server.rs` actually does in the v0.3.6 build; behavior that requires BlueBubbles (BB) is called out per-endpoint.

For the longer narrative — inbound webhooks, Supabase queue path, architecture diagram — see `README.md`. This file is just the HTTP surface.

## Connecting

- **Base URL:** `http://<mac-mini-host>:3847` (port set by `[server].port` in `bridge.toml`; default `3847`).
- **Bind address:** `[server].host` defaults to `127.0.0.1`. To call Bridge from another machine, either set `host = "0.0.0.0"` in `bridge.toml` (and put the port behind Tailscale / WireGuard / SSH / a reverse proxy with auth — see below), or run an SSH tunnel from the caller.
- **Auth:** none on the inbound API. Bridge trusts anyone who can reach the port. Do not expose `3847` publicly without a reverse proxy that adds authentication.
- **Content-Type:** every POST takes and returns `application/json`. Errors have the shape `{"error":"<message>"}`; enum-validation errors also include `"valid":[...]` listing accepted values.

## Status codes

| Code | Meaning |
|---|---|
| `200` | Success |
| `400` | Missing required field, invalid enum, malformed JSON, incompatible field combination |
| `413` | Attachment exceeds `[bluebubbles].max_attachment_bytes` (default 100 MB) |
| `500` | Send failed for a non-BB reason (e.g. AppleScript error) |
| `502` | BlueBubbles returned an error, or hung past 15s *and* `chat.db` showed no matching outbound row |
| `503` | Feature requires BlueBubbles (`/react`, `/typing`, `/mark-read`, attachments / inline replies / effects on `/send`) and BB is not configured. Body is `{"error":"bluebubbles not configured"}` on `/react`, `/typing`, `/mark-read`; on `/send` it's `{"error":"bluebubbles not configured — <feature> unavailable"}` where `<feature>` is `inline replies`, `send effects`, or `attachments`. |

## `POST /send`

Three request shapes share this endpoint.

### 1. Plain text 1:1 (AppleScript — no BB required)

```json
{"phone": "+15551234567", "text": "Hello!"}
```

HTTP `/send` plain text intentionally stays on the AppleScript path even when BB is configured. The BB routing for plain text only applies to the Supabase queue worker (v0.3.5). If you want plain-text 1:1 sends to go through BB, enqueue into Supabase instead of calling `/send`.

### 2. Inline reply and / or send-with-effect (BB required)

```json
{"phone": "+1...", "text": "...", "reply_to_message_id": "<GUID>"}
{"phone": "+1...", "text": "...", "effect": "fireworks"}
{"phone": "+1...", "text": "...", "reply_to_message_id": "<GUID>", "effect": "confetti"}
```

| Field | Type | Required | Notes |
|---|---|---|---|
| `phone` | string | yes | E.164 |
| `text` | string | yes | Required whenever `reply_to_message_id` or `effect` is present |
| `reply_to_message_id` | string | no | GUID of the message being replied to (typically from an inbound webhook) |
| `reply_to_part_index` | integer | no | Part index for multi-part replies; usually `0` |
| `effect` | string | no | See valid labels below |

Valid `effect` labels (12):
`slam`, `loud`, `gentle`, `invisible_ink`, `confetti`, `lasers`, `fireworks`, `happy_birthday`, `shooting_star`, `sparkles`, `echo`, `spotlight`.

Unknown label → `400 {"error":"unknown effect: <label>","valid":[...]}`.

### 3. Attachment (BB required)

```json
{
  "phone": "+1...",
  "text": "optional caption",
  "attachment": {
    "source": "url" | "path" | "base64",
    "url":      "https://...",         // when source=url
    "path":     "/abs/path/file.png",  // when source=path
    "data":     "<base64 bytes>",      // when source=base64
    "filename":  "kitten.png",         // optional; auto-detected from URL/path; recommended for base64
    "mime_type": "image/png"           // optional; sniffed from bytes or inferred from filename
  }
}
```

Rules:
- `attachment` **cannot** be combined with `reply_to_message_id` or `effect` in a single call — BB's `/message/attachment` route rejects those fields. Bridge returns `400` early; split into two sends.
- If `text` is included alongside `attachment`, Bridge sends the attachment via BB first, then sends the text as a follow-up via AppleScript so it threads onto the same conversation Messages.app just opened.
- Size cap is `[bluebubbles].max_attachment_bytes` (default 100 MB). URL fetches abort mid-stream; `path`/`base64` fail fast with `413`.

### `/send` response shapes

| Path | Response |
|---|---|
| Plain text 1:1 (success) | `200 {"success":true}` |
| Plain text 1:1 (AppleScript fail) | `500 {"error":"Send failed: ..."}` |
| Inline reply / effect (success) | `200 {"success":true}` |
| Inline reply / effect (BB hung, verified via chat.db) | `200 {"success":true,"verified_via":"chat_db"}` |
| Inline reply / effect (BB hung, not verified) | `502 {"error":"bluebubbles did not confirm delivery within 15s..."}` |
| Attachment only (success) | `200 {"success":true}` (plus `"verified_via":"chat_db"` if BB hung but Bridge confirmed via chat.db) |
| Attachment + text (both succeeded) | `200 {"success":true,"attachment_sent":true,"text_sent":true}` |
| Attachment + text (text follow-up failed, attachment landed) | `200 {"success":true,"attachment_sent":true,"text_sent":false,"text_error":"<msg>"}` |
| BB returned an error | `502 {"error":"<bb message>"}` |
| BB unconfigured, feature requires it | `503 {"error":"bluebubbles not configured — ..."}` |

`verified_via: "chat_db"` is **not** a normal-path field — it appears only when BB's HTTP response hung but the message did land in `chat.db`. Treat it as a regular success.

## `POST /send-group`

```json
{"phones": ["+15551234567", "+15555550100"], "text": "Hey everyone!"}
```

Routing (v0.3.6):

| Situation | Path | Response |
|---|---|---|
| Existing group chat + BB configured | BB `/message/text` against the chat.db `guid` (v0.3.5) | `200 {"success":true}` |
| Existing group chat + BB unconfigured | osascript | `200 {"success":true}` |
| New chat + BB configured + every participant has prior iMessage history in chat.db | BB `chat/new` (atomic create + send, ~1s) | `200 {"success":true,"chat_guid":"..."}` — persist this GUID for future `/react` / `/typing` / `/mark-read` calls against this chat |
| New chat + BB configured + any participant is SMS-only or service-unknown | **Skip BB**, fall through to GUI automation. v0.3.6 capability gate — BB's `chat/new` is iMessage-only and silently drops the message on mixed-OS sets. | `200 {"success":true}` with no `chat_guid` |
| New chat + BB unconfigured (or BB failed) | GUI automation (Cmd+N → keystroke → send, ~8s, serialized through a mutex) | `200 {"success":true}` with no `chat_guid` |

Other responses: `400` (`phones` empty or `text` empty), `500` (group send failed on AppleScript path), `502` (BB error). BB errors on the existing-chat path log a warning and fall through to AppleScript rather than returning `502` directly.

## `POST /react` (BB required)

Add or remove a tapback. One of `phone` or `chat_guid` must be supplied.

```json
{"phone": "+15551234567", "target_message_id": "<GUID>", "reaction": "loved"}
{"chat_guid": "iMessage;+;chat<hex>", "target_message_id": "<GUID>", "reaction": "liked"}
{"phone": "+15551234567", "target_message_id": "<GUID>", "reaction": "loved", "remove": true}
```

| Field | Type | Required | Notes |
|---|---|---|---|
| `target_message_id` | string | yes | GUID from an inbound webhook |
| `reaction` | string | yes | One of the six labels below |
| `phone` | string | one of | E.164 for 1:1 — Bridge derives the chat GUID |
| `chat_guid` | string | one of | Explicit GUID — required for group chats |
| `remove` | boolean | no | `true` to undo a previously-sent tapback |

Valid `reaction` labels (6): `loved`, `liked`, `disliked`, `laughed`, `emphasized`, `questioned`. Unknown label → `400` with the `valid` list.

Responses: `200 {"success":true}`, `400`, `502`, `503`.

## `POST /typing` (BB required)

Show or clear the typing indicator. One of `phone` or `chat_guid` required.

```json
{"phone": "+15551234567", "active": true}
{"chat_guid": "iMessage;-;+15551234567", "active": false}
```

Responses: `200 {"success":true}`, `400`, `502`, `503`.

## `POST /mark-read` (BB required)

```json
{"phone": "+15551234567"}
{"chat_guid": "iMessage;-;+15551234567"}
```

Responses: `200 {"success":true}`, `400`, `502`, `503`.

## `GET /health`

Unauthenticated, cached internally for ~2s, safe to poll.

```json
{
  "ok": true,
  "version": "0.3.6",
  "uptime_s": 3621,
  "last_chat_db_poll_ago_s": 1,
  "last_outbound_send_ago_s": 47,
  "chat_db_readable": true,
  "webhook_reachable": true,
  "supabase_reachable": true,
  "outbound_queue_depth": 3,
  "dead_lettered_count": 0,
  "degraded_reason": null
}
```

| Field | Type | Notes |
|---|---|---|
| `ok` | boolean | `false` iff `degraded_reason` is non-null |
| `version` | string | Crate version (`CARGO_PKG_VERSION`) |
| `uptime_s` | number | Process uptime in seconds |
| `last_chat_db_poll_ago_s` | number\|null | `null` until the first chat.db poll completes |
| `last_outbound_send_ago_s` | number\|null | `null` if no outbound send has been observed yet |
| `chat_db_readable` | boolean | True once Bridge has successfully opened `~/Library/Messages/chat.db` |
| `webhook_reachable` | boolean\|null | `null` if no webhook has been called yet, else last call's result |
| `supabase_reachable` | boolean\|null | `null` if Supabase isn't configured |
| `outbound_queue_depth` | number\|null | `null` if Supabase isn't configured or schema is incompatible |
| `dead_lettered_count` | number\|null | Same gating as `outbound_queue_depth` |
| `degraded_reason` | string\|null | One of `chat_db_unreadable`, `webhook_auth_rejected`, `supabase_auth_rejected`, `supabase_schema_incompatible` |

`degraded_reason` is the single field to alert on.

## `curl` cheat sheet

```bash
HOST=http://<mac-mini>:3847

# Health
curl -fsS $HOST/health

# Plain 1:1 text
curl -fsS -X POST $HOST/send \
  -H 'content-type: application/json' \
  -d '{"phone":"+15551234567","text":"hi"}'

# Send with effect
curl -fsS -X POST $HOST/send \
  -H 'content-type: application/json' \
  -d '{"phone":"+15551234567","text":"🎉","effect":"confetti"}'

# Inline reply
curl -fsS -X POST $HOST/send \
  -H 'content-type: application/json' \
  -d '{"phone":"+15551234567","text":"got it","reply_to_message_id":"<GUID>"}'

# Attachment from URL
curl -fsS -X POST $HOST/send \
  -H 'content-type: application/json' \
  -d '{"phone":"+15551234567","attachment":{"source":"url","url":"https://example.com/cat.jpg"}}'

# Attachment from local path with caption
curl -fsS -X POST $HOST/send \
  -H 'content-type: application/json' \
  -d '{"phone":"+15551234567","text":"check this","attachment":{"source":"path","path":"/Users/me/Pictures/cat.jpg"}}'

# Group send
curl -fsS -X POST $HOST/send-group \
  -H 'content-type: application/json' \
  -d '{"phones":["+15551234567","+15555550100"],"text":"hey"}'

# Tapback
curl -fsS -X POST $HOST/react \
  -H 'content-type: application/json' \
  -d '{"phone":"+15551234567","target_message_id":"<GUID>","reaction":"loved"}'

# Remove a tapback
curl -fsS -X POST $HOST/react \
  -H 'content-type: application/json' \
  -d '{"phone":"+15551234567","target_message_id":"<GUID>","reaction":"loved","remove":true}'

# Typing indicator
curl -fsS -X POST $HOST/typing \
  -H 'content-type: application/json' \
  -d '{"phone":"+15551234567","active":true}'

# Mark a chat as read
curl -fsS -X POST $HOST/mark-read \
  -H 'content-type: application/json' \
  -d '{"phone":"+15551234567"}'
```
