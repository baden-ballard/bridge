use tracing::{info, warn};

use crate::sender::{run_osascript, OSASCRIPT_TIMEOUT};

/// Escape text for AppleScript string literals
fn escape_applescript(text: &str) -> String {
    text.replace('\\', "\\\\").replace('"', "\\\"")
}

/// Open a conversation in Messages.app, which triggers a read receipt.
/// Uses the imessage:// URL scheme — only needs Automation permission.
///
/// Routed through `sender::run_osascript` so the call serializes against
/// every other osascript invocation under `OSASCRIPT_LOCK`. Otherwise a
/// watcher-fired read receipt could re-focus Messages.app mid-flight of a
/// concurrent `/send` or GUI `/send-group` and steer keystrokes into the
/// wrong conversation (the 2026-05-06 incident).
pub fn send_read_receipt(phone: &str) -> anyhow::Result<()> {
    let escaped = escape_applescript(phone);

    let script = format!(
        r#"do shell script "open imessage://{}""#,
        escaped
    );

    let output = run_osascript(&script, OSASCRIPT_TIMEOUT)?;

    if output.status.success() {
        info!(phone = %phone, "Read receipt sent");
    } else {
        let stderr = String::from_utf8_lossy(&output.stderr);
        warn!(phone = %phone, error = %stderr, "Read receipt may not have sent");
    }
    Ok(())
}
