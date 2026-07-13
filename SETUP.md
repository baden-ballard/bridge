# Bridge — Setup

## Quick install (new Mac)

One curl | bash, no clone, no Rust toolchain. Downloads the latest
prebuilt universal binary from GitHub Releases, installs a launchd
user agent, and renders `~/.bridge/bridge.toml` from the env vars
you pass in.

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

Required env vars on first install: `BRIDGE_WEBHOOK_URL`,
`BRIDGE_AUTH_HEADER`.

Optional:

| Var | Purpose |
|---|---|
| `BRIDGE_VERSION` | Pin to a specific release tag (default: latest) |
| `SUPABASE_URL` + `SUPABASE_SERVICE_ROLE_KEY` | Enable outbound polling from Supabase (both required together) |
| `SUPABASE_PHONE_FILTER` | Optional — restrict outbound polling to a single phone (testing convenience) |
| `BLUEBUBBLES_URL` + `BLUEBUBBLES_PASSWORD` | Enable tapbacks / typing / group-create via BlueBubbles Server (both required together) |
| `ALERT_WEBHOOK_URL` | Error alerts destination (Discord / Slack / ntfy / custom) |
| `BRIDGE_NODE_NAME` | Label on alert payloads when running on multiple Macs (default: `$(hostname -s)`) |

Rerunning the bootstrap is safe: it re-downloads the binary and
rewrites the plist, but leaves an existing `~/.bridge/bridge.toml`
untouched. Edit the TOML by hand for ongoing config changes.

## Permissions

Bridge needs three macOS permissions. Automation prompts fire on first
send (not at install time); the other two must be granted by hand in
System Settings — the install script prints these deep links.

1. **Full Disk Access** — add `~/.bridge/bin/bridge`
   (required to read `~/Library/Messages/chat.db`)
   ```
   open "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_AllFiles"
   ```

2. **Accessibility** — add `/usr/bin/osascript`
   (required for typing indicators and AppleScript-driven sends)
   ```
   open "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_Accessibility"
   ```

3. **Automation** — approve Messages + System Events when prompted
   ```
   open "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_Automation"
   ```

After granting Full Disk Access, `launchctl kickstart -k gui/$(id -u)/com.bridge.daemon`
to restart Bridge so it picks up the new permission.

## Local dev

```bash
git clone https://github.com/baden-ballard/bridge.git && cd bridge
cargo build --release
./scripts/install-launchd.sh
```

Uses the same plist label (`com.bridge.daemon`) as the one-shot
installer, so the two paths are mutually exclusive on a given Mac —
pick one.
