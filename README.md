# Bridge

Self-hosted iMessage/SMS gateway. Runs on a Mac, reads incoming texts from `chat.db`, forwards them to your apps via webhooks, and sends replies through Messages.app. Drop-in replacement for commercial services like Loop.

---

## Quick install (new Mac)

No clone, no Rust toolchain. Downloads the prebuilt universal binary from the latest GitHub Release, writes `~/.bridge/bridge.toml` from the env vars you pass, installs a launchd user agent, and prints the three System Settings panes you need to click.

```bash
curl -fsSL https://raw.githubusercontent.com/baden-ballard/bridge/master/scripts/bootstrap.sh \
  | BRIDGE_WEBHOOK_URL="https://my-app.example.com/api/webhooks/sms-inbound" \
    BRIDGE_AUTH_HEADER="Basic xxxx" \
    BRIDGE_APP_NAME="my-app" \
    SUPABASE_URL="https://xxx.supabase.co" \
    SUPABASE_SERVICE_ROLE_KEY="eyJ..." \
    BRIDGE_NODE_NAME="mac-2" \
    bash
```

**Required on first install:** `BRIDGE_WEBHOOK_URL`, `BRIDGE_AUTH_HEADER`.

**Optional:**

| Var | Purpose |
|---|---|
| `BRIDGE_APP_NAME` | Tenant name written into `[[apps]]` (default: `my-app`) |
| `BRIDGE_VERSION` | Pin to a specific release tag (default: latest) |
| `BRIDGE_REPO` | Override the source repo (default: `baden-ballard/bridge`). Use with a private fork. |
| `SUPABASE_URL` + `SUPABASE_SERVICE_ROLE_KEY` | Enable Supabase outbound polling (both required together) |
| `SUPABASE_PHONE_FILTER` | Optional — restrict outbound polling to a single phone (testing convenience) |
| `BLUEBUBBLES_URL` + `BLUEBUBBLES_PASSWORD` | Enable tapbacks / typing / group-create via BlueBubbles Server |
| `ALERT_WEBHOOK_URL` | Error alerts destination (Discord / Slack / ntfy / custom) |
| `BRIDGE_NODE_NAME` | Label on alert payloads when running on multiple Macs (default: `$(hostname -s)`) |

Rerunning bootstrap is safe: it re-downloads the binary and rewrites the plist, but leaves an existing `~/.bridge/bridge.toml` untouched.

**Private forks:** if `BRIDGE_REPO` points at a private repo, run `gh auth login` first. The installer auto-detects `gh` and switches to authenticated downloads; otherwise the unauthenticated `curl` calls 404.

After it finishes, Bridge is running under launchd as `com.bridge.daemon`. It won't actually do anything useful until you grant the three macOS permissions below.

---

## macOS permissions

All three live in **System Settings → Privacy & Security**. The bootstrap script prints deep links; the equivalent manual navigation is listed here.

### 1. Full Disk Access (required — Bridge reads `chat.db`)

Add `~/.bridge/bin/bridge` (or `<repo>/target/release/bridge` if you installed from source).

```
open "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_AllFiles"
```

Without this, Bridge starts but crashes on every poll with `unable to open database file`.

### 2. Accessibility (required for group-chat creation / typing indicators)

Add `/usr/bin/osascript`.

```
open "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_Accessibility"
```

### 3. Automation (required for all outbound sends)

Approve the prompts that appear when Bridge runs its first send. The entries only show up in the Automation list *after* the first attempt — send a test message to trigger them, then toggle Messages and System Events on.

```
open "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_Automation"
```

After changing Full Disk Access, restart Bridge so it picks up the new permission:

```bash
launchctl kickstart -k "gui/$(id -u)/com.bridge.daemon"
```

### Checklist

| Permission | Add | Required for |
|---|---|---|
| Full Disk Access | `~/.bridge/bin/bridge` | Reading incoming messages |
| Accessibility | `/usr/bin/osascript` | Creating group chats, typing indicators |
| Automation | osascript → Messages + System Events | Sending all messages |

> **Heads up:** macOS sometimes silently revokes these after an OS upgrade. If Bridge suddenly stops working after a system update, recheck all three.

---

## Configuration

`~/.bridge/bridge.toml` is the source of truth. The bootstrap script writes it on first install; after that, edit it by hand.

```toml
[server]
port = 3847
host = "127.0.0.1"

[[apps]]
name = "my-app"
webhook_url = "https://my-app.example.com/api/webhooks/sms-inbound"
auth_header = "Basic YOUR_TOKEN"
# bypass_header = "vercel-bypass-token"       # Vercel preview protection
# phones = ["+15555550100"]                   # optional allow-list

[supabase]
url = "https://xxx.supabase.co"
service_role_key = "eyJ..."
# phone_filter = "+15555550100"               # optional — restrict polling to one number (testing)

[alerts]
# webhook_url = "https://discord.com/api/webhooks/xxx/yyy"
node_name = "mac-2"

[filter]
mode = "all"                                  # or "single"
# target_phone = "+15555550100"               # required when mode = "single"

[polling]
chat_db_interval_ms = 2000
supabase_interval_ms = 3000

[paths]
chat_db = "~/Library/Messages/chat.db"
state_file = "~/.bridge/state.json"
```

After editing, restart Bridge:

```bash
launchctl kickstart -k "gui/$(id -u)/com.bridge.daemon"
```

See [`bridge.toml.example`](./bridge.toml.example) for every supported field with comments.

---

## BlueBubbles integration (recommended)

[BlueBubbles Server](https://bluebubbles.app) is a local helper that talks to iMessage via Apple's private framework. Bridge runs with or without it, but **with it configured you get materially better behavior** — and several features only work with it.

| Capability | Without BlueBubbles | With BlueBubbles |
|---|---|---|
| Inbound auto-read-receipts | `osascript open imessage://...` (foregrounds Messages.app on every inbound) | BB private API (no UI activation) |
| Outbound 1:1 send (Supabase queue worker) | `tell application "Messages" to send` osascript | BB `/message/text` (v0.3.5) |
| Outbound 1:1 send (HTTP `/send` plain text) | osascript | osascript — intentional; the BB routing applies to the queue worker, not HTTP plain-text sends |
| Group chat **create** | GUI automation (Cmd+N → keystroke recipients → send), ~8s, fragile | BB `chat/new` atomic create+send (~1s), iMessage-only participant set required (v0.3.6 capability gate). Mixed-OS / unknown-service participants fall back to GUI automation. |
| Group chat send to **existing** chat | osascript | BB `/message/text` against existing chat GUID (v0.3.5) |
| Tapbacks (`/react`) | 503 "bluebubbles not configured" | BB private API |
| Typing indicators (`/typing`) | 503 | BB private API |
| Mark-as-read API (`/mark-read`) | 503 | BB private API |
| Attachments / effects / inline replies in `/send` | 503 | BB private API |

If you only need plain 1:1 text in/out, you can run Bridge without BB. For anything else, BB is the right answer.

### Install BlueBubbles Server

1. Download and install **BlueBubbles Server** from [bluebubbles.app](https://bluebubbles.app).
2. Open the BB Server app:
   - Set a **Server Password** (Settings → Server → Server Password).
   - Enable **Private API** (Settings → Server → Private API). When prompted, install the BlueBubbles Helper extension. Without this, tapbacks and group create won't work.
3. Confirm BB is reachable:
   ```bash
   curl -G "http://127.0.0.1:1234/api/v1/server/info" \
     --data-urlencode "password=YOUR_BB_PASSWORD"
   ```
   You should get a 200 JSON response with `"private_api":true` and `"helper_connected":true`.

### Configure Bridge to use BlueBubbles

Add to `~/.bridge/bridge.toml`:

```toml
[bluebubbles]
server_url = "http://127.0.0.1:1234"
password   = "YOUR_BB_PASSWORD"
```

Restart Bridge:

```bash
launchctl kickstart -k "gui/$(id -u)/com.bridge.daemon"
```

The startup log will report `BlueBubbles integration enabled — /react, /typing, and group creation routed through BB`. If BB isn't reachable at startup Bridge logs the failure but continues; BB-required endpoints will return 502 until BB comes back.

### Recipes

All examples assume Bridge is running on `localhost:3847`. None of these endpoints require auth on the Bridge side — that's why you don't expose `:3847` to the public internet.

**Create or send to a group chat:**

```bash
curl -X POST http://localhost:3847/send-group \
  -H "Content-Type: application/json" \
  -d '{"phones":["+15551234567","+15555550100"],"text":"Hello group!"}'
```

With BlueBubbles configured and no existing chat for the participant set, BB creates the chat and sends the first message atomically (~1s). The response includes the new `chat_guid` you can key future tapbacks/typing against:

```json
{ "success": true, "chat_guid": "any;+;5b8881d248d44fd19b58c8d5c7002254" }
```

If a chat with the same participants already exists, Bridge sends into it instead and returns `{"success":true}` (no `chat_guid`, since none was created). If BB fails or isn't configured, Bridge falls back to GUI automation, which still produces a working chat but takes ~8s and is serialized through a mutex (no concurrent GUI creates can race).

**Send a tapback / reaction:**

```bash
# Loved on a 1:1 message — Bridge resolves the chat GUID from the phone:
curl -X POST http://localhost:3847/react \
  -H "Content-Type: application/json" \
  -d '{
    "phone": "+15551234567",
    "target_message_id": "59F3EB3A-6EB8-4B52-8B3D-D7A9A4FC3EA8",
    "reaction": "loved"
  }'

# Loved on a group message — pass the chat_guid explicitly:
curl -X POST http://localhost:3847/react \
  -H "Content-Type: application/json" \
  -d '{
    "chat_guid": "iMessage;+;chat12345...",
    "target_message_id": "ABC-DEF-...",
    "reaction": "loved"
  }'

# Remove a tapback you previously sent:
curl -X POST http://localhost:3847/react \
  -H "Content-Type: application/json" \
  -d '{
    "phone": "+15551234567",
    "target_message_id": "59F3EB3A-6EB8-4B52-8B3D-D7A9A4FC3EA8",
    "reaction": "loved",
    "remove": true
  }'
```

`reaction` is one of `loved`, `liked`, `disliked`, `laughed`, `emphasized`, `questioned`. `target_message_id` is the GUID Bridge sent you in the inbound webhook (`message_id` field) or that came back from a previous outbound — it's iMessage's stable identifier for the message you're reacting to.

**Show / hide a typing indicator:**

```bash
# Start typing in a 1:1:
curl -X POST http://localhost:3847/typing \
  -H "Content-Type: application/json" \
  -d '{"phone":"+15551234567","active":true}'

# Stop typing:
curl -X POST http://localhost:3847/typing \
  -H "Content-Type: application/json" \
  -d '{"phone":"+15551234567","active":false}'

# In a group chat, use chat_guid:
curl -X POST http://localhost:3847/typing \
  -H "Content-Type: application/json" \
  -d '{"chat_guid":"iMessage;+;chat12345...","active":true}'
```

Typing indicators auto-expire on the recipient's device after a few seconds — you don't strictly need to send `active:false`, but it's polite to.

**Mark a chat as read:**

```bash
curl -X POST http://localhost:3847/mark-read \
  -H "Content-Type: application/json" \
  -d '{"phone":"+15551234567"}'
```

`phone` or `chat_guid` — one or the other. The contact sees "Read" status next to the messages you marked.

**Send an attachment (image, video, file) via `/send`:**

```bash
# From a public URL — Bridge fetches it server-side:
curl -X POST http://localhost:3847/send \
  -H "Content-Type: application/json" \
  -d '{
    "phone": "+15551234567",
    "text": "Check this out",
    "attachment": { "source": "url", "url": "https://example.com/photo.jpg" }
  }'

# From a local file path readable by Bridge:
curl -X POST http://localhost:3847/send \
  -H "Content-Type: application/json" \
  -d '{
    "phone": "+15551234567",
    "attachment": { "source": "path", "path": "/Users/me/photo.jpg" }
  }'

# From base64 bytes:
curl -X POST http://localhost:3847/send \
  -H "Content-Type: application/json" \
  -d '{
    "phone": "+15551234567",
    "attachment": { "source": "base64", "data": "iVBORw0KG...", "filename": "img.png", "mime_type": "image/png" }
  }'
```

**Send a screen / bubble effect:**

```bash
curl -X POST http://localhost:3847/send \
  -H "Content-Type: application/json" \
  -d '{"phone":"+15551234567","text":"Happy birthday!","effect":"happy_birthday"}'
```

`effect` is one of `slam`, `loud`, `gentle`, `invisible_ink`, `confetti`, `lasers`, `fireworks`, `happy_birthday`, `shooting_star`, `sparkles`, `echo`, `spotlight`.

**Send an inline reply (threaded reply):**

```bash
curl -X POST http://localhost:3847/send \
  -H "Content-Type: application/json" \
  -d '{
    "phone": "+15551234567",
    "text": "Yeah, agreed",
    "reply_to_message_id": "ORIG-MSG-GUID",
    "reply_to_part_index": 0
  }'
```

`reply_to_part_index` is `0` for the first text part of a multi-part message; usually leave it `0` unless the inbound message was multi-part.

### Inbound auto-read-receipts

When a contact sends you a message, Bridge marks the conversation as read so the contact's device sees "Read" status. Without BlueBubbles, this is done by running `osascript open imessage://<phone>` — which brings Messages.app to the foreground as a side effect on every inbound message. With BlueBubbles configured, Bridge instead calls BB's private-API `mark_read` — no UI activation, no focus theft, no race with concurrent osascript work.

This is automatic when `[bluebubbles]` is configured. No flag to flip.

### When BlueBubbles isn't reachable

If BB times out or returns an error, Bridge falls back automatically:

| Endpoint | Fallback |
|---|---|
| `/send-group` (create case) | GUI automation (Cmd+N keystroke flow), serialized through a process-wide mutex |
| `/send-group` (existing chat) | osascript send to the chat_guid |
| `/react`, `/typing`, `/mark-read` | `502 Bad Gateway` |
| Inbound auto-read-receipt | `osascript open imessage://...` (legacy path) |

Concurrent osascript invocations of any kind hold a shared mutex for the duration of the AppleScript subprocess, so the GUI group-create flow can't be raced by 1:1 sends or read-receipt opens.

---

## Updating to a new version

**On each Mac that was installed with the bootstrap:** re-run the same one-liner. It'll fetch the latest release, rewrite the plist, reload launchd, and leave your `bridge.toml` alone. You can pin to a specific tag with `BRIDGE_VERSION=v0.2.3`.

```bash
curl -fsSL https://raw.githubusercontent.com/baden-ballard/bridge/master/scripts/bootstrap.sh | bash
```

(Env vars aren't required on re-run — the existing `bridge.toml` is preserved.)

**Cutting a new release** (from this repo, on the dev Mac):

```bash
git tag v0.2.1
git push origin v0.2.1
```

GitHub Actions (`.github/workflows/release.yml`) builds a universal macOS binary (aarch64 + x86_64 via `lipo`), hashes it, and publishes it as a Release with `bridge-macos-universal.tar.gz` + `SHA256SUMS` + the plist template + the config example. Bootstrap scripts on all Macs pick up the new release on their next run.

---

## Uninstall

```bash
launchctl unload ~/Library/LaunchAgents/com.bridge.daemon.plist
rm ~/Library/LaunchAgents/com.bridge.daemon.plist
rm -rf ~/.bridge
```

Then remove the three permission grants from System Settings if you want a clean slate.

---

## Managing multiple Macs

Today: there's no central control plane. Each Mac runs its own independent Bridge with its own `bridge.toml`, identified in alerts by `BRIDGE_NODE_NAME`. Recommended operational setup:

- **Remote shell to each Mac:** install [Tailscale](https://tailscale.com) on every node and enable Tailscale SSH. Gives stable hostnames and NAT-traversal for free; `ssh mac-2 'tail -f ~/.bridge/bridge.log'` and `ssh mac-2 'launchctl kickstart -k gui/$(id -u)/com.bridge.daemon'` become routine.
- **Passive dashboard:** point every Mac's `ALERT_WEBHOOK_URL` at the same Discord/Slack channel. Each alert carries `node_name` in the payload, so you can tell which Mac fired it.
- **Rolling updates:** tag a new release (above) and `ssh mac-N 'curl -fsSL .../bootstrap.sh | bash'` on each node.

A proper `bridge fleet status` CLI + `/status` HTTP endpoint is a future add — the current setup is enough for a handful of Macs managed by one person.

---

## Operations

```bash
# Logs
tail -f ~/.bridge/bridge.log

# Dead-letter log (inbound webhook forward failures)
tail -f ~/.bridge/inbound-deadletter.log

# Restart
launchctl kickstart -k "gui/$(id -u)/com.bridge.daemon"

# Stop / unload
launchctl unload ~/Library/LaunchAgents/com.bridge.daemon.plist

# Health
curl http://localhost:3847/health
# → {
#     "ok": true,
#     "version": "0.3.6",
#     "uptime_s": 3621,
#     "last_chat_db_poll_ago_s": 1,
#     "last_outbound_send_ago_s": 47,
#     "chat_db_readable": true,
#     "webhook_reachable": true,
#     "supabase_reachable": true,
#     "outbound_queue_depth": 3,
#     "dead_lettered_count": 0,
#     "degraded_reason": null
#   }
```

`degraded_reason` is the most useful field for monitoring — it's `null` when healthy, or one of `chat_db_unreadable` / `webhook_auth_rejected` / `supabase_auth_rejected` / `supabase_schema_incompatible` when degraded. The response is cached for 2s to keep `/health` cheap to poll.

Bridge writes `last_seen_rowid` to `~/.bridge/state.json` on every successful poll (atomic tmp-file-plus-rename). On startup, if `state.json` is missing, Bridge initializes to `MAX(ROWID)` from `chat.db` — it does **not** replay history. If `state.json` is corrupt, Bridge falls back to the default rather than crashing.

---

## Local development

When you're iterating on the Rust code and want to run your locally-built binary instead of a release:

```bash
git clone https://github.com/baden-ballard/bridge.git && cd bridge
cargo build --release
cp bridge.toml.example ~/.bridge/bridge.toml   # edit as needed
./scripts/install-launchd.sh
```

Uses the same plist label (`com.bridge.daemon`) as the bootstrap path, so the two are mutually exclusive on a given Mac — pick one. The local-dev plist points at `<repo>/target/release/bridge`, so moving the repo breaks it.

Run the test suite:

```bash
cargo test
```

30 unit + integration tests cover atomic state I/O, token-bucket burst/refill, outbound claim idempotency, backoff progression, Supabase filter logic, webhook retry/dead-letter, and phone-filter enforcement. All tests use `wiremock` — no live Supabase / `chat.db` / Messages access required.

---

## Status

Phase A (process supervision + durable outbound queue) is merged on `master`.

| Capability | Status |
|---|---|
| Inbound: `chat.db` polling + webhook forward | ✅ live |
| Inbound: retry w/ exponential backoff + dead-letter log | ✅ live |
| Outbound: HTTP `POST /send` (one-shot) | ✅ live |
| Outbound: Supabase-queue polling (multi-attempt, durable) | ✅ live |
| Outbound: idempotency key + exactly-once guard | ✅ live |
| Outbound: per-recipient rate limiting | ✅ live |
| Group chat send + create | ✅ live |
| launchd supervision (auto-start, auto-restart) | ✅ live |
| Atomic state persistence for `last_seen_rowid` | ✅ live |
| Graceful SIGTERM w/ in-flight drain | ✅ live |
| Error alerts via user-configurable webhook | ✅ live |
| Prebuilt universal binary + one-shot installer | ✅ live |
| HMAC-signed webhook payloads (`X-Bridge-Signature`) | ✅ live |
| `/health` with degraded reason, queue depth, dead-letter count | ✅ live |
| `bridge fleet` central-management CLI | ⏳ future |

---

## Integration contract (for consumer apps)

Your app talks to Bridge two ways:

1. **Bridge POSTs webhooks to your app** when something happens in Messages (new text, tapback, attachment, read receipt, edit, unsend).
2. **Your app POSTs to Bridge's HTTP server** to send, react, show a typing indicator, or mark a chat as read.

There's also a Supabase queue path for durable outbound — preferred for production, see section 3.

### Where Bridge lives

- **URL:** `http://127.0.0.1:3847` by default (configurable via `[server]` in `bridge.toml`). Bound to localhost; change `host = "0.0.0.0"` and put it behind a reverse proxy / firewall if you need network access.
- **Inbound auth:** **none.** Bridge's HTTP server does not check any header on incoming requests. Anyone who can reach the port can send, react, or type. Do not expose port 3847 to the public internet.
- **Outbound auth (webhooks):** Bridge signs every webhook it sends to your app with the `auth_header` value you configured in `bridge.toml` — that's the header your app must verify.

### 1. Webhooks — Bridge → your app

Bridge POSTs JSON to every `[[apps]].webhook_url` the moment the underlying row lands in `chat.db`.

**Headers on every webhook:**

| Header | Value |
|---|---|
| `Content-Type` | `application/json` |
| `Authorization` | Literal value of `apps[].auth_header` (e.g. `Basic xxx`, `Bearer xxx`). Your endpoint must verify this — it's the only proof the request came from Bridge. |
| `X-Bridge-Signature` | `sha256=<hex>` HMAC-SHA256 of the raw body, sent only when `BRIDGE_WEBHOOK_SECRET` env or `[webhook].secret` TOML is set. Optional tamper-detection layer. |
| `X-Vercel-Protection-Bypass` | Sent if `apps[].bypass_header` is configured (for Vercel preview deployments). |

**Response Bridge expects from your app:** any `2xx`. Body is ignored.

**Retry behavior:** 3 attempts with 1s / 3s / 10s backoff, 15s timeout per attempt. `4xx` is treated as permanent (no retry) and the payload is appended as structured JSON to `~/.bridge/inbound-deadletter.log`. `5xx` and network errors are retried.

**Event types** — distinguished by the top-level `event` field:

| `event` | Fires when |
|---|---|
| `message_inbound` | Contact sent a text or iMessage |
| `attachment_inbound` | Contact sent media (image, video, file) |
| `tapback_inbound` | Contact added or removed an emoji reaction on one of your outbound messages |
| `read_receipt` | Contact read one of your outbound messages |
| `message_edited` | Contact edited a message they sent |
| `message_unsent` | Contact unsent a message they sent |

#### `message_inbound`

```json
{
  "event": "message_inbound",
  "contact": "+15551234567",
  "text": "Hello!",
  "message_type": "imessage",
  "message_id": "bridge-42-1700000000",
  "reply_to": {
    "message_id": "ORIG-GUID",
    "thread_originator_part": "0:0:0"
  },
  "effect": {
    "kind": "expressive",
    "id": "com.apple.messages.effect.CKConfettiEffect",
    "label": "confetti"
  }
}
```

| Field | Notes |
|---|---|
| `contact` | Sender phone in E.164 |
| `text` | Plain text (attributedBody fallback handled internally) |
| `message_type` | `"imessage"` or `"sms"` |
| `message_id` | Stable ID generated by Bridge: `bridge-<chat.db ROWID>-<unix_timestamp>` |
| `reply_to` | Present only if the inbound message was a threaded reply to one of yours |
| `effect` | Present only if the message carried a screen/bubble effect; `label` is `null` if Bridge doesn't recognize the `id` |

#### `attachment_inbound`

```json
{
  "event": "attachment_inbound",
  "contact": "+15551234567",
  "text": "check it out",
  "attachments": [
    { "type": "image/jpeg", "path": "/var/folders/.../IMG_1234.jpg", "filename": "IMG_1234.jpg" }
  ]
}
```

`path` is the local filesystem path on the Mac running Bridge — your app can't read it directly unless it's co-located. For remote consumers, have Bridge co-located or add a file-fetch endpoint to your own service.

#### `tapback_inbound`

```json
{
  "event": "tapback_inbound",
  "contact": "+15551234567",
  "reaction": "loved",
  "action": "added",
  "target_message_id": "ORIG-GUID"
}
```

`reaction` is one of `loved`, `liked`, `disliked`, `laughed`, `emphasized`, `questioned`. `action` is `"added"` or `"removed"`. `target_message_id` is the GUID of the message the tapback is attached to (usually an outbound one of yours).

#### `read_receipt`

```json
{
  "event": "read_receipt",
  "contact": "+15551234567",
  "target_message_id": "OUT-GUID"
}
```

#### `message_edited`

```json
{
  "event": "message_edited",
  "contact": "+15551234567",
  "target_message_id": "EDIT-GUID",
  "new_text": "updated text"
}
```

#### `message_unsent`

```json
{
  "event": "message_unsent",
  "contact": "+15551234567",
  "target_message_id": "UNSENT-GUID"
}
```

**Dedup:** If your app also receives the same iMessages through another path (e.g. a commercial SMS provider in parallel), dedup on your side — Bridge does not dedup, it forwards everything it sees. A reasonable key is `sha256(contact + trim(text) + floor(received_at/5))`.

### 2. HTTP endpoints — your app → Bridge

> A focused HTTP-only reference (request/response shapes, every status code, curl cheat sheet) lives in [`API.md`](API.md). Use this section for context and the linked file as the paste-into-your-client reference.

All endpoints accept and return `application/json`. Every error response has the shape `{"error": "<message>"}`; enum-validation errors also include `"valid": [...]` listing accepted values.

**Status codes used across endpoints:**

| Code | Meaning |
|---|---|
| `200` | Success |
| `400` | Missing required field, invalid enum, malformed JSON, incompatible combination |
| `413` | Attachment exceeds the configured size limit |
| `502` | BlueBubbles failed or didn't confirm delivery within 15s |
| `503` | Feature requires BlueBubbles (e.g. tapbacks, effects, attachments) and it isn't configured |
| `500` | Send failed for another reason (AppleScript error, etc.) |

#### `POST /send` — send a text, attachment, reply, or effect

```bash
curl -X POST http://localhost:3847/send \
  -H "Content-Type: application/json" \
  -d '{"phone":"+15551234567","text":"Hello!"}'
```

Request body:

| Field | Type | Required | Notes |
|---|---|---|---|
| `phone` | string | yes | E.164 format (`+15551234567`) |
| `text` | string | conditional | Required unless sending an attachment alone |
| `reply_to_message_id` | string | no | GUID of the message to thread against. Requires BlueBubbles. |
| `reply_to_part_index` | integer | no | Part index for multi-part replies (usually `0`) |
| `effect` | string | no | One of `slam`, `loud`, `gentle`, `invisible_ink`, `confetti`, `lasers`, `fireworks`, `happy_birthday`, `shooting_star`, `sparkles`, `echo`, `spotlight`. Requires BlueBubbles. |
| `attachment` | object | no | See below. Requires BlueBubbles. Cannot combine with `reply_to_*` or `effect` in a single request. |

`attachment` object:

| Field | Type | Required | Notes |
|---|---|---|---|
| `source` | string | yes | `"url"`, `"path"`, or `"base64"` |
| `url` | string | when `source="url"` | `https://` URL Bridge will fetch server-side |
| `path` | string | when `source="path"` | Absolute local path readable by the Bridge process |
| `data` | string | when `source="base64"` | Base64-encoded bytes |
| `filename` | string | no | Auto-detected from URL/path if omitted |
| `mime_type` | string | no | Auto-detected if omitted |

Success response (`200`):

```json
{ "success": true }
```

Response variants you may also see:

- **Attachment-only send** — bare `{"success":true}`. Adds `"verified_via":"chat_db"` *only* when BlueBubbles v1.9.9 hung the HTTP response and Bridge confirmed the row landed in `chat.db`. Treat that as a normal success.
- **Inline reply / effect send** — same: bare `{"success":true}`, plus `"verified_via":"chat_db"` on the BB-hang fallback path.
- **Attachment + text combo** — `{"success":true,"attachment_sent":true,"text_sent":true}`. If the text follow-up fails (the attachment still landed), Bridge returns `200 {"success":true,"attachment_sent":true,"text_sent":false,"text_error":"<msg>"}` so callers can recover without re-uploading the attachment. `"verified_via":"chat_db"` may also be present on either of these when the BB hang fallback fired.

Example error (`400`):

```json
{ "error": "unknown effect: disco", "valid": ["slam","loud","gentle","invisible_ink","confetti","lasers","fireworks","happy_birthday","shooting_star","sparkles","echo","spotlight"] }
```

#### `POST /send-group` — send to a group chat (creates one if it doesn't exist)

```bash
curl -X POST http://localhost:3847/send-group \
  -H "Content-Type: application/json" \
  -d '{"phones":["+15551234567","+15555550100"],"text":"Hey everyone!"}'
```

| Field | Type | Required |
|---|---|---|
| `phones` | string[] | yes — array of E.164 numbers |
| `text` | string | yes |

Behavior depends on whether a chat already exists for that exact participant set, whether BlueBubbles is configured, and (for new chats) whether every participant has confirmed iMessage history:

- **Existing chat + BlueBubbles configured** → BB `/message/text` against the chat.db `guid`. No Messages.app activation. Response: `{"success":true}`. (v0.3.5)
- **Existing chat + BlueBubbles unconfigured** → osascript. Response: `{"success":true}`.
- **New chat + BlueBubbles configured + every participant has prior iMessage history in chat.db** → BB's `chat/new` creates the chat and sends the first message atomically (~1s). Response: `{"success":true,"chat_guid":"..."}`. Use the returned `chat_guid` for any subsequent `/react`, `/typing`, or `/mark-read` calls keyed against the new chat.
- **New chat + BlueBubbles configured + any participant is SMS-only or has no service history** → Bridge skips BB entirely and falls through to GUI automation. This is the v0.3.6 capability gate: BB's `chat/new` is iMessage-only and silently drops the message on mixed-OS sets, so Bridge refuses to call it. Response: `{"success":true}` with no `chat_guid`.
- **New chat + BlueBubbles unconfigured (or BB failed)** → GUI automation (~8s, serialized through a mutex). Response: `{"success":true}` with no `chat_guid`.

See [BlueBubbles integration](#bluebubbles-integration-recommended) for the recommended setup.

#### `POST /react` — add or remove an emoji tapback. **Requires BlueBubbles.**

```bash
curl -X POST http://localhost:3847/react \
  -H "Content-Type: application/json" \
  -d '{"phone":"+15551234567","target_message_id":"ORIG-GUID","reaction":"loved"}'
```

| Field | Type | Required | Notes |
|---|---|---|---|
| `target_message_id` | string | yes | GUID received in an inbound webhook |
| `reaction` | string | yes | `loved`, `liked`, `disliked`, `laughed`, `emphasized`, `questioned` |
| `phone` | string | one of | E.164 of the 1:1 chat (Bridge resolves the chat GUID) |
| `chat_guid` | string | one of | Explicit chat GUID — required for group chats |
| `remove` | boolean | no | `true` to undo a previously-sent tapback |

Success response (`200`): `{"success": true}`.

#### `POST /typing` — turn the typing indicator on or off. **Requires BlueBubbles.**

```json
{ "phone": "+15551234567", "active": true }
```

| Field | Type | Required |
|---|---|---|
| `active` | boolean | yes |
| `phone` **or** `chat_guid` | string | yes — one or the other |

Success response (`200`): `{"success": true}`.

#### `POST /mark-read` — mark a chat as read. **Requires BlueBubbles.**

```json
{ "phone": "+15551234567" }
```

`phone` **or** `chat_guid` required. Success response (`200`): `{"success": true}`.

#### `GET /health` — unauthenticated, cached 2s internally, safe to poll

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

`degraded_reason` is `null` when healthy, or one of `chat_db_unreadable`, `webhook_auth_rejected`, `supabase_auth_rejected`, `supabase_schema_incompatible` when degraded. This is the single field to watch in a monitoring dashboard.

### 3. Outbound via Supabase queue (preferred for production)

Instead of calling `POST /send` directly, insert an outbound row into Supabase and let Bridge pick it up. This gives you durable retry and exactly-once semantics that the fire-and-forget HTTP path can't.

**Columns Bridge expects on the `messages` table** (your consumer app owns this schema; create it via your own migration tool):

| Column | Bridge behavior |
|---|---|
| `id` (pk) | Reads to identify row |
| `phone_number` | Reads — recipient |
| `body` | Reads — message text |
| `direction` | Reads — filters to `'outbound'` |
| `idempotency_key` (uuid, unique) | Reads — exactly-once guard across retries |
| `attempt_count` (int, default 0) | Reads + atomically increments on claim (optimistic concurrency) |
| `attempted_at` (timestamp) | Writes on claim |
| `delivered_at` (timestamp) | Writes `now()` on successful send |
| `channel_attempted` (text) | Writes `'bridge'` on claim |
| `channel_delivered` (text) | Writes `'bridge'` on successful send |
| `error_reason` (text) | Writes on failed attempt |
| `dead_lettered_at` (timestamp) | Writes `now()` after 5 failed attempts; worker stops retrying |

**Query Bridge issues:** `SELECT ... WHERE direction='outbound' AND delivered_at IS NULL AND dead_lettered_at IS NULL`. A row is live in the queue until either `delivered_at` or `dead_lettered_at` is set.

**Delivery semantics:**

- **Exactly-once under normal conditions.** On retry (`attempt_count > 1`), Bridge checks `chat.db` for a matching outgoing send in the last 120s. If found, the row is marked delivered without re-sending. This handles the crash-after-AppleScript-send case.
- **At-least-once under pathological conditions.** A very slow AppleScript send that gets killed before `chat.db` records it, then retried, could produce a duplicate. Extremely rare; the 120s lookback window is the guard.

**Retry backoff:** `[2s, 5s, 15s, 60s, 300s]` between attempts for the same row. After 5 attempts `dead_lettered_at` is set and your consumer app is expected to surface the dead-letter to an admin view or alert.

**Rate limit:** Per-recipient token bucket — 1 msg/sec steady, burst 3. When throttled, Bridge leaves the row unclaimed; the next poll retries. Prevents iMessage shadow-throttling.

### 4. What Bridge does NOT do (yet)

- Route different apps to different channels based on recipient capability (e.g. RCS fallback).
- Auto-detect schema drift. If your consumer app's migration hasn't landed yet, Bridge's outbound worker pauses (via `supabase_schema_incompatible` degraded state) until the schema is in place — but inbound forwarding continues normally.
- Authenticate inbound HTTP calls. The server trusts anyone who can reach the port.

---

## Architecture

```
┌──────────────────────────────────────────────────────────┐
│  Bridge — Rust binary, launchd-supervised                │
│                                                          │
│  INBOUND                                                 │
│  ~/Library/Messages/chat.db                              │
│    ↳ poll every 2s (ROWID > last_seen)                   │
│    ↳ filter by app.phones (or all)                       │
│    ↳ POST inbound webhook payload                        │
│    ↳ 3x retry w/ 1s/3s/10s backoff                       │
│    ↳ permanent fail → ~/.bridge/inbound-deadletter.log   │
│                                                          │
│  OUTBOUND (Supabase queue path)                          │
│  Supabase `messages` table                               │
│    ↳ poll every 3s for delivered_at IS NULL AND          │
│       dead_lettered_at IS NULL                           │
│    ↳ atomic claim (attempt_count optimistic concurrency) │
│    ↳ token-bucket rate-limit per recipient               │
│    ↳ osascript → Messages.app                            │
│    ↳ on success: channel_delivered='bridge', delivered_at│
│    ↳ on failure: error_reason, schedule retry per        │
│       [2s, 5s, 15s, 60s, 300s]                           │
│    ↳ after 5 attempts: dead_lettered_at                  │
│                                                          │
│  OUTBOUND (HTTP API path)                                │
│  POST 127.0.0.1:3847/send                                │
│    ↳ fire-and-forget, no queue semantics                 │
│                                                          │
│  HEALTH                                                  │
│  GET  127.0.0.1:3847/health → {"ok":true, ...}           │
│                                                          │
│  STATE                                                   │
│  ~/.bridge/state.json — last_seen_rowid, atomic writes   │
└──────────────────────────────────────────────────────────┘
```

---

## Error alerts

Bridge can POST a small JSON body to a webhook of your choice whenever something breaks: an iMessage/SMS send fails, Bridge enters a degraded state (chat.db unreadable, Supabase auth rejected, webhook auth rejected, schema incompatible), or a webhook forward is permanently dead-lettered. This lets the operator see failures on their phone in real time instead of having to poll `/health`.

**Alerting is off by default.** When neither env nor TOML supplies a webhook URL, Bridge runs exactly as before with no extra log noise.

### Configure

```toml
[alerts]
webhook_url = "https://discord.com/api/webhooks/xxx/yyy"   # Discord / Slack / ntfy / Pushover / custom
node_name   = "office-mini"                                 # optional; falls back to hostname
```

Or via env (wins over the file; empty string = unset):

```bash
export BRIDGE_ALERT_WEBHOOK_URL="https://discord.com/api/webhooks/xxx/yyy"
export BRIDGE_NODE_NAME="office-mini"
```

### Payload

Every alert is a single POST with:

```json
{
  "content": "[Bridge:office-mini] send_failure: iMessage+SMS both failed to ***4567: osascript exit 1",
  "node": "office-mini",
  "kind": "send_failure",
  "detail": "iMessage+SMS both failed to ***4567: osascript exit 1",
  "ts": "2026-04-22T15:04:05+00:00"
}
```

Discord renders the `content` field natively; other services (Slack, ntfy, custom relays) can consume the structured `node` / `kind` / `detail` / `ts` fields instead.

### What triggers an alert

| `kind` | Source | When |
|---|---|---|
| `chat_db_unreadable` | `DegradedState` transition | chat.db missing or SQLite error |
| `webhook_auth_rejected` | `DegradedState` transition | a configured webhook returned 401/403 after retries |
| `supabase_auth_rejected` | `DegradedState` transition | Supabase REST returned 401/403 |
| `supabase_schema_incompatible` | `DegradedState` transition | M4 columns missing on `messages` |
| `send_failure` | `sender::send_message` | iMessage *and* SMS both failed for an individual contact |
| `send_group_failure` | `sender::send_via_gui` | group chat GUI automation failed |
| `webhook_dead_letter` | `webhook::write_inbound_deadletter` | an inbound forward was dead-lettered after retries |

**Privacy note.** Phone numbers in alert payloads are masked to the last four digits (e.g. `***4567`) so the third-party relay (Discord, Slack, ntfy) never sees a full E.164 number. `stderr` output from AppleScript failures is clipped to 200 chars.

### Debounce

Repeated alerts with the same `kind` are suppressed for 5 minutes so a hot retry loop cannot spam the webhook. Different `kind` values fire independently. Recovery (degraded → healthy) does **not** produce an alert in this version.

### Guarantees

- Fire-and-forget: `alert()` never blocks the main loop and never propagates HTTP errors up.
- 5-second timeout on the POST itself.
- Transport failures and non-2xx responses are logged at `warn` and dropped.

---

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `unable to open database file` | Full Disk Access not granted to `~/.bridge/bin/bridge`. See Permissions. |
| `osascript is not allowed to send keystrokes` | Accessibility not granted to `/usr/bin/osascript`. |
| AppleScript permission errors | Automation not granted. Run a test send to trigger the prompt, then approve. |
| Webhook returns 405 | App's endpoint doesn't accept POST, or URL path is wrong. |
| Webhook returns 4xx repeatedly, no retries | Bridge treats 4xx as permanent. Check `~/.bridge/inbound-deadletter.log` for the raw payload + reason. |
| Outbound rows stuck with `delivered_at IS NULL` | Check `error_reason` on the row. Common: iMessage recipient unreachable, rate-limit, or AppleScript permission lapse. After 5 attempts the row moves to `dead_lettered_at`. |
| Duplicate outbound messages | Usually means the consumer app's send-and-poll timed out before Bridge marked the row, then fell back to a secondary provider. Check `attempt_count` and `delivered_at` timestamps. |
| Bridge won't start under launchd | `launchctl list \| grep bridge`. If the exit code is non-zero, `tail ~/.bridge/bridge.log` for the startup banner — it reports which dependency (chat.db, webhook, Supabase) is unreachable. |
| Bridge stopped working after macOS update | Recheck all three permissions — macOS sometimes silently revokes them on OS upgrade. |
