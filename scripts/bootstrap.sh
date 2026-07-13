#!/bin/bash
# Bridge one-shot installer.
#
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/baden-ballard/bridge/master/scripts/bootstrap.sh \
#     | BRIDGE_WEBHOOK_URL=... BRIDGE_AUTH_HEADER=... [SUPABASE_URL=...] bash
#
# Fetches the latest prebuilt `bridge` binary from the GitHub Release
# assets, installs it under `~/.bridge/bin/bridge`, renders a launchd user
# agent, and (if no config exists yet) writes a `~/.bridge/bridge.toml`
# from env vars.
#
# Required env vars for first install (when no ~/.bridge/bridge.toml yet):
#   BRIDGE_WEBHOOK_URL         — destination URL for your consumer app
#   BRIDGE_AUTH_HEADER         — Authorization header value, e.g. "Basic xxxx"
#   BRIDGE_APP_NAME            — optional tenant name written into bridge.toml (default: "my-app")
#
# Optional env vars:
#   BRIDGE_VERSION             — pin to a specific release tag (default: latest)
#   SUPABASE_URL               — enables the [supabase] block (URL + key required together)
#   SUPABASE_SERVICE_ROLE_KEY
#   SUPABASE_PHONE_FILTER      — optional: restrict outbound polling to one number (testing)
#   BLUEBUBBLES_URL            — enables [bluebubbles] (both required)
#   BLUEBUBBLES_PASSWORD
#   ALERT_WEBHOOK_URL          — enables [alerts].webhook_url
#   BRIDGE_NODE_NAME           — [alerts].node_name (default: $(hostname -s))

set -euo pipefail

# ---------- Constants ----------
# REPO can be overridden via env (e.g. `BRIDGE_REPO=MyOrg/bridge`) so that
# private forks can use the same installer one-liner.
REPO="${BRIDGE_REPO:-baden-ballard/bridge}"
LABEL="com.bridge.daemon"
BRIDGE_HOME="${HOME}/.bridge"
BIN_DIR="${BRIDGE_HOME}/bin"
BIN_PATH="${BIN_DIR}/bridge"
CONFIG_PATH="${BRIDGE_HOME}/bridge.toml"
LOG_PATH="${BRIDGE_HOME}/bridge.log"
PLIST_DIR="${HOME}/Library/LaunchAgents"
PLIST_PATH="${PLIST_DIR}/${LABEL}.plist"
TARBALL="bridge-macos-universal.tar.gz"
SUMS="SHA256SUMS"

# ---------- Pretty printing ----------
log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m!!\033[0m %s\n'  "$*" >&2; }
die()  { printf '\033[1;31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

# ---------- 1. Platform check ----------
if [ "$(uname -s)" != "Darwin" ]; then
    die "Bridge only supports macOS; detected $(uname -s)."
fi

# ---------- 1b. GitHub auth detection ----------
# If the user has `gh` installed and authenticated, use it for API calls and
# asset downloads. This is required for private forks (unauthenticated curl
# against raw.githubusercontent.com or releases/download 404s) and is a nice
# upgrade even on public repos (cleaner rate-limit behavior).
HAVE_GH=0
if command -v gh >/dev/null 2>&1 && gh auth status >/dev/null 2>&1; then
    HAVE_GH=1
fi

# ---------- 2. Install dirs ----------
mkdir -p "${BRIDGE_HOME}" "${BIN_DIR}" "${PLIST_DIR}"

# ---------- 3. Resolve release tag ----------
resolve_tag() {
    if [ -n "${BRIDGE_VERSION:-}" ]; then
        echo "${BRIDGE_VERSION}"
        return
    fi
    local tag=""
    if [ "${HAVE_GH}" -eq 1 ]; then
        tag="$(gh api "repos/${REPO}/releases/latest" --jq .tag_name 2>/dev/null || true)"
    else
        # Public repo — no auth needed. Parse tag_name out of the JSON. The
        # grep/sed combo avoids a jq dependency.
        local api="https://api.github.com/repos/${REPO}/releases/latest"
        tag="$(curl -fsSL "${api}" | grep -m1 '"tag_name"' | sed -E 's/.*"tag_name":[[:space:]]*"([^"]+)".*/\1/')"
    fi
    if [ -z "${tag}" ]; then
        die "Could not resolve latest release tag for ${REPO}. Set BRIDGE_VERSION=vX.Y.Z to pin, or run 'gh auth login' if the repo is private."
    fi
    echo "${tag}"
}

TAG="$(resolve_tag)"
log "Installing Bridge ${TAG} to ${BRIDGE_HOME}"

ASSET_BASE="https://github.com/${REPO}/releases/download/${TAG}"
TMP_DIR="$(mktemp -d -t bridge-bootstrap)"
trap 'rm -rf "${TMP_DIR}"' EXIT

# ---------- 4. Download + verify + extract ----------
if [ "${HAVE_GH}" -eq 1 ]; then
    log "Downloading ${TARBALL} and ${SUMS} via gh (authed)"
    gh release download "${TAG}" --repo "${REPO}" --dir "${TMP_DIR}" \
        --pattern "${TARBALL}" --pattern "${SUMS}" \
        || die "gh release download failed for ${REPO}@${TAG}"
else
    log "Downloading ${TARBALL}"
    curl -fsSL -o "${TMP_DIR}/${TARBALL}" "${ASSET_BASE}/${TARBALL}" \
        || die "Failed to download ${TARBALL}. If ${REPO} is private, install 'gh' and run 'gh auth login', or set BRIDGE_REPO."

    log "Downloading ${SUMS}"
    curl -fsSL -o "${TMP_DIR}/${SUMS}" "${ASSET_BASE}/${SUMS}" \
        || die "Failed to download ${SUMS} from ${ASSET_BASE}."
fi

log "Verifying checksum"
(
    cd "${TMP_DIR}"
    # The SHA256SUMS file may list multiple assets; pull out the tarball
    # line and feed it to shasum for verification.
    grep -E "[[:space:]]${TARBALL}\$" "${SUMS}" > "${SUMS}.tarball"
    if ! shasum -a 256 -c "${SUMS}.tarball" >/dev/null; then
        echo "checksum mismatch for ${TARBALL}" >&2
        exit 1
    fi
)

log "Extracting binary to ${BIN_PATH}"
tar -xzf "${TMP_DIR}/${TARBALL}" -C "${TMP_DIR}"
if [ ! -f "${TMP_DIR}/bridge" ]; then
    die "Tarball did not contain a 'bridge' binary."
fi
mv "${TMP_DIR}/bridge" "${BIN_PATH}"
chmod +x "${BIN_PATH}"

# Strip the quarantine xattr so launchd / Gatekeeper don't refuse to exec
# the unsigned binary. Harmless if the attribute isn't there.
xattr -d com.apple.quarantine "${BIN_PATH}" 2>/dev/null || true

# ---------- 5. Render bridge.toml from env (unless one already exists) ----------
render_config() {
    local node_name="${BRIDGE_NODE_NAME:-$(hostname -s)}"

    # Required when we're rendering fresh.
    local missing=()
    [ -z "${BRIDGE_WEBHOOK_URL:-}" ] && missing+=("BRIDGE_WEBHOOK_URL")
    [ -z "${BRIDGE_AUTH_HEADER:-}" ] && missing+=("BRIDGE_AUTH_HEADER")
    if [ "${#missing[@]}" -gt 0 ]; then
        die "No ${CONFIG_PATH} found and required env vars are missing: ${missing[*]}.
Set them and rerun, or create ${CONFIG_PATH} by hand (see bridge.toml.example)."
    fi
    local app_name="${BRIDGE_APP_NAME:-my-app}"

    # Supabase requires URL + service_role_key together. PHONE_FILTER is
    # optional (testing convenience: scope outbound polling to one number).
    local have_supabase=0
    if [ -n "${SUPABASE_URL:-}" ] || [ -n "${SUPABASE_SERVICE_ROLE_KEY:-}" ]; then
        if [ -z "${SUPABASE_URL:-}" ] || [ -z "${SUPABASE_SERVICE_ROLE_KEY:-}" ]; then
            die "Supabase partially configured. Set both SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY (or leave both unset)."
        fi
        have_supabase=1
    fi

    local have_bb=0
    if [ -n "${BLUEBUBBLES_URL:-}" ] || [ -n "${BLUEBUBBLES_PASSWORD:-}" ]; then
        if [ -z "${BLUEBUBBLES_URL:-}" ] || [ -z "${BLUEBUBBLES_PASSWORD:-}" ]; then
            die "BlueBubbles partially configured. Set both BLUEBUBBLES_URL and BLUEBUBBLES_PASSWORD (or leave both unset)."
        fi
        have_bb=1
    fi

    log "Writing ${CONFIG_PATH}"

    {
        echo "# Generated by scripts/bootstrap.sh on $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        echo "# Edit freely — future bootstrap runs leave this file alone once it exists."
        echo
        echo "[server]"
        echo "port = 3847"
        echo 'host = "127.0.0.1"'
        echo
        echo "[[apps]]"
        printf 'name = "%s"\n' "${app_name}"
        printf 'webhook_url = "%s"\n' "${BRIDGE_WEBHOOK_URL}"
        printf 'auth_header = "%s"\n' "${BRIDGE_AUTH_HEADER}"
        echo

        if [ "${have_supabase}" -eq 1 ]; then
            echo "[supabase]"
            printf 'url = "%s"\n' "${SUPABASE_URL}"
            printf 'service_role_key = "%s"\n' "${SUPABASE_SERVICE_ROLE_KEY}"
            if [ -n "${SUPABASE_PHONE_FILTER:-}" ]; then
                printf 'phone_filter = "%s"\n' "${SUPABASE_PHONE_FILTER}"
            fi
            echo
        fi

        if [ "${have_bb}" -eq 1 ]; then
            echo "[bluebubbles]"
            printf 'server_url = "%s"\n' "${BLUEBUBBLES_URL}"
            printf 'password = "%s"\n'   "${BLUEBUBBLES_PASSWORD}"
            echo
        fi

        echo "[alerts]"
        if [ -n "${ALERT_WEBHOOK_URL:-}" ]; then
            printf 'webhook_url = "%s"\n' "${ALERT_WEBHOOK_URL}"
        fi
        printf 'node_name = "%s"\n' "${node_name}"
        echo

        echo "[filter]"
        echo 'mode = "all"'
        echo

        echo "[polling]"
        echo "chat_db_interval_ms = 2000"
        echo "supabase_interval_ms = 3000"
        echo

        echo "[paths]"
        echo 'chat_db = "~/Library/Messages/chat.db"'
        echo 'state_file = "~/.bridge/state.json"'
    } > "${CONFIG_PATH}"

    chmod 600 "${CONFIG_PATH}"
}

if [ -f "${CONFIG_PATH}" ]; then
    log "Existing config preserved at ${CONFIG_PATH}"
else
    render_config
fi

# ---------- 6. Render launchd plist ----------
log "Writing ${PLIST_PATH}"
cat > "${PLIST_PATH}" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>${LABEL}</string>

    <key>ProgramArguments</key>
    <array>
        <string>${BIN_PATH}</string>
    </array>

    <key>WorkingDirectory</key>
    <string>${BRIDGE_HOME}</string>

    <key>RunAtLoad</key>
    <true/>

    <key>KeepAlive</key>
    <true/>

    <key>ThrottleInterval</key>
    <integer>10</integer>

    <key>ExitTimeOut</key>
    <integer>10</integer>

    <key>ProcessType</key>
    <string>Interactive</string>

    <key>StandardOutPath</key>
    <string>${LOG_PATH}</string>

    <key>StandardErrorPath</key>
    <string>${LOG_PATH}</string>

    <key>EnvironmentVariables</key>
    <dict>
        <key>PATH</key>
        <string>/usr/local/bin:/usr/bin:/bin</string>
        <key>RUST_LOG</key>
        <string>bridge=info</string>
    </dict>
</dict>
</plist>
PLIST

# ---------- 7. (Re)load the launchd service ----------
if launchctl list | awk '{print $3}' | grep -Fxq "${LABEL}"; then
    log "Unloading previous ${LABEL}"
    launchctl unload "${PLIST_PATH}" 2>/dev/null || true
fi

log "Loading ${LABEL}"
launchctl load "${PLIST_PATH}"

sleep 1
STATUS_LINE="$(launchctl list | awk -v label="${LABEL}" '$3 == label {print $0}')"
if [ -z "${STATUS_LINE}" ]; then
    die "${LABEL} failed to load. Check ${LOG_PATH}."
fi

PID="$(echo "${STATUS_LINE}" | awk '{print $1}')"
EXIT_CODE="$(echo "${STATUS_LINE}" | awk '{print $2}')"

# ---------- 8. Log tail ----------
if [ -f "${LOG_PATH}" ]; then
    log "Last 10 lines of ${LOG_PATH}"
    tail -n 10 "${LOG_PATH}" || true
fi

# ---------- 9. Permissions checklist ----------
cat <<EOF

$(printf '\033[1;32m==> Bridge installed.\033[0m')
  Binary:  ${BIN_PATH}
  Config:  ${CONFIG_PATH}
  Plist:   ${PLIST_PATH}
  Log:     ${LOG_PATH}
  Status:  PID=${PID} LAST_EXIT=${EXIT_CODE}

$(printf '\033[1;33m==> Grant permissions (required — Bridge cannot read iMessage without these):\033[0m')

  1. Full Disk Access — add ${BIN_PATH}
     open "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_AllFiles"

  2. Accessibility — add /usr/bin/osascript
     open "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_Accessibility"

  3. Automation — approve Messages + System Events prompts on first send
     open "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension?Privacy_Automation"

  (Automation prompts appear on first send, not at install time.)

$(printf '\033[1;34m==> Useful commands:\033[0m')

  tail -f ${LOG_PATH}
  launchctl kickstart -k gui/\$(id -u)/${LABEL}
  launchctl unload ${PLIST_PATH}

EOF
