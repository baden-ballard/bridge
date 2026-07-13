#!/bin/bash
# Install the Bridge launchd user agent.
#
# Copies scripts/com.bridge.daemon.plist into ~/Library/LaunchAgents,
# substituting @HOME@ / @BRIDGE_DIR@ with real paths, then loads the
# service and verifies it is running.

set -euo pipefail

LABEL="com.bridge.daemon"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BRIDGE_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
PLIST_SRC="${SCRIPT_DIR}/${LABEL}.plist"
PLIST_DST_DIR="${HOME}/Library/LaunchAgents"
PLIST_DST="${PLIST_DST_DIR}/${LABEL}.plist"
CONFIG_DIR="${HOME}/.bridge"

echo "=== Installing ${LABEL} launchd agent ==="

if [ ! -f "${PLIST_SRC}" ]; then
    echo "ERROR: plist template not found at ${PLIST_SRC}" >&2
    exit 1
fi

if [ ! -x "${BRIDGE_DIR}/target/release/bridge" ]; then
    echo "WARNING: ${BRIDGE_DIR}/target/release/bridge not found."
    echo "Build first with: cargo build --release"
fi

mkdir -p "${PLIST_DST_DIR}"
mkdir -p "${CONFIG_DIR}"

# Render the template with concrete paths. sed with | as delimiter so $HOME
# with slashes doesn't break the substitution.
sed \
    -e "s|@HOME@|${HOME}|g" \
    -e "s|@BRIDGE_DIR@|${BRIDGE_DIR}|g" \
    "${PLIST_SRC}" > "${PLIST_DST}"

echo "Wrote ${PLIST_DST}"

# Unload any previous version first so launchctl picks up changes.
if launchctl list | awk '{print $3}' | grep -Fxq "${LABEL}"; then
    echo "Unloading previous ${LABEL}..."
    launchctl unload "${PLIST_DST}" 2>/dev/null || true
fi

echo "Loading ${LABEL}..."
launchctl load "${PLIST_DST}"

# Verify: launchctl list prints "PID STATUS LABEL". A numeric PID in column 1
# means the service is running. "-" means it's loaded but not currently
# running (launchd will start it on demand).
sleep 1
STATUS_LINE="$(launchctl list | awk -v label="${LABEL}" '$3 == label {print $0}')"

if [ -z "${STATUS_LINE}" ]; then
    echo "ERROR: ${LABEL} is not loaded" >&2
    exit 1
fi

PID="$(echo "${STATUS_LINE}" | awk '{print $1}')"
EXIT="$(echo "${STATUS_LINE}" | awk '{print $2}')"

echo ""
echo "=== Status ==="
echo "${STATUS_LINE}"
echo ""

if [ "${PID}" = "-" ]; then
    if [ "${EXIT}" = "0" ]; then
        echo "${LABEL} is loaded; launchd will start it on its next schedule."
    else
        echo "WARNING: ${LABEL} loaded but previous exit code was ${EXIT}."
        echo "Check ${CONFIG_DIR}/bridge.log for the last error."
    fi
else
    echo "${LABEL} is running (pid ${PID})."
fi

echo ""
echo "Useful commands:"
echo "  tail -f ${CONFIG_DIR}/bridge.log                     # watch logs"
echo "  launchctl kickstart -k gui/\$(id -u)/${LABEL}         # restart"
echo "  launchctl unload ${PLIST_DST}                        # stop + unload"
