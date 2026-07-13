mod alerter;
mod bluebubbles;
mod config;
mod degraded;
mod effects;
mod observability;
mod presence;
mod sender;
mod server;
mod shutdown;
mod state;
mod watcher;
mod webhook;
mod worker;

use alerter::Alerter;
use bluebubbles::BlueBubblesClient;
use config::Config;
use degraded::DegradedState;
use observability::ObservedState;
use reqwest::Client;
use server::{HealthContext, Server};
use shutdown::ShutdownToken;
use state::State;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::signal::unix::{signal, SignalKind};
use tracing::{error, info, warn};
use watcher::{InboundEvent, PollCursor};
use webhook::WebhookRouter;
use worker::OutboundWorker;

const VERSION: &str = env!("CARGO_PKG_VERSION");

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("bridge=info")),
        )
        .init();

    match run().await {
        Ok(()) => Ok(()),
        Err(e) => {
            error!(error = %e, "Bridge exiting non-zero — launchd will restart");
            Err(e)
        }
    }
}

async fn run() -> anyhow::Result<()> {
    let config_path = find_config_path()?;
    info!(path = %config_path.display(), "Loading config");
    let config = Config::load(&config_path)?;

    let chat_db_path = config.chat_db_path();
    let state_path = config.state_file_path();

    startup_banner(&config, &chat_db_path, &state_path).await?;

    // Load / initialize persistent state.
    let mut state = State::load(&state_path);
    let is_fresh_state =
        state.last_seen_rowid == 0 && state.last_seen_date_read == 0;
    if is_fresh_state {
        let max_rowid = watcher::get_max_rowid(&chat_db_path)?;
        let (max_read, max_edited, max_retracted) =
            watcher::get_max_update_timestamps(&chat_db_path)?;
        state.last_seen_rowid = max_rowid;
        state.last_seen_date_read = max_read;
        state.last_seen_date_edited = max_edited;
        state.last_seen_date_retracted = max_retracted;
        state.save(&state_path)?;
        info!(
            rowid = max_rowid,
            date_read = max_read,
            date_edited = max_edited,
            date_retracted = max_retracted,
            "Initialized state to current chat.db high-water marks"
        );
    }

    // Inbound phone filter
    let phone_filter = match config.filter.mode.as_str() {
        "single" => config.filter.target_phone.clone(),
        _ => None,
    };
    if let Some(ref phone) = phone_filter {
        info!(phone = %phone, "Inbound filter: single number");
    } else {
        info!("Inbound filter: all messages");
    }

    for app in &config.apps {
        info!(
            name = %app.name,
            url = %app.webhook_url,
            phone_filter = ?app.phones,
            "Registered app"
        );
    }

    let signing_secret = config.resolve_webhook_secret();
    if signing_secret.is_some() {
        info!("Outbound webhook signing enabled.");
    } else {
        warn!("BRIDGE_WEBHOOK_SECRET unset — outbound webhook forwards will not be signed.");
    }

    // Error-alerts: build the Alerter early so DegradedState, sender,
    // and webhook modules can all reach it. Disabled by default — when
    // no webhook URL resolves, the Alerter's fire paths are no-ops and
    // nothing is logged on startup.
    let alert_webhook_url = config.resolve_alert_webhook_url();
    let node_name = config.resolve_node_name();
    if alert_webhook_url.is_some() {
        info!(
            node = %node_name,
            "Error alerts enabled — failures will POST to the configured webhook"
        );
    }
    let alerter = Arc::new(Alerter::new(alert_webhook_url, node_name));
    alerter::install_global(alerter.clone());

    // Shared degraded-state tracker + observability stats for /health.
    let degraded = Arc::new(DegradedState::new().with_alerter(alerter.clone()));
    let observed = Arc::new(ObservedState::new(config.supabase.is_some()));

    let router = Arc::new(
        WebhookRouter::new(config.apps.clone())
            .with_signing_secret(signing_secret)
            .with_observability(degraded.clone(), observed.clone()),
    );

    // BlueBubbles client constructed up front so the outbound worker (W3)
    // can route 1:1 sends through BB before the HTTP server starts.
    let bluebubbles_client = config
        .bluebubbles
        .as_ref()
        .map(|bb| Arc::new(BlueBubblesClient::from_config(bb)));
    if bluebubbles_client.is_some() {
        if let Some(ref bb) = config.bluebubbles {
            info!(
                url = %bb.server_url,
                "BlueBubbles integration enabled — /react, /typing, group creation, and Supabase outbound routed through BB"
            );
        }
    } else {
        info!("BlueBubbles unconfigured — /react and /typing will return 503");
    }

    // Durable outbound worker (replaces the legacy Supabase poller).
    let worker = config.supabase.as_ref().map(|sb| {
        info!(url = %sb.url, "Supabase outbound worker enabled");
        Arc::new(
            OutboundWorker::new(
                sb.url.clone(),
                sb.service_role_key.clone(),
                sb.phone_filter.clone(),
                chat_db_path.clone(),
            )
            .with_observability(degraded.clone(), observed.clone())
            .with_bluebubbles(bluebubbles_client.clone()),
        )
    });

    // Shared shutdown signal for main loop + worker.
    let shutdown = ShutdownToken::new();
    spawn_signal_listener(shutdown.clone());

    // Start HTTP server (fire and forget — dies with the process).
    let supabase_health = config.supabase.as_ref().map(|sb| {
        server::SupabaseHealthClient::new(sb.url.clone(), sb.service_role_key.clone())
    });
    let health_ctx = HealthContext {
        version: VERSION.to_string(),
        started_at: observed.started_at,
        degraded: degraded.clone(),
        observed: observed.clone(),
        supabase: supabase_health,
    };
    let http_server = Server::new(
        config.server.host.clone(),
        config.server.port,
        chat_db_path.clone(),
        Arc::new(health_ctx),
    )
    .with_bluebubbles(bluebubbles_client.clone());
    tokio::spawn(async move {
        if let Err(e) = http_server.start().await {
            error!(error = %e, "HTTP server failed");
        }
    });

    // Spawn outbound worker.
    let worker_handle = worker.clone().map(|w| {
        let interval = Duration::from_millis(config.polling.supabase_interval_ms);
        let sd = shutdown.clone();
        tokio::spawn(async move { w.run(interval, sd).await })
    });

    info!(
        version = VERSION,
        "Bridge started. Polling chat.db every {}ms. HTTP API on {}:{}",
        config.polling.chat_db_interval_ms, config.server.host, config.server.port
    );

    // Main inbound loop.
    let inbound_interval = Duration::from_millis(config.polling.chat_db_interval_ms);

    loop {
        if shutdown.is_triggered() {
            info!("Shutdown signaled — exiting main loop");
            break;
        }

        let cursor = PollCursor {
            last_seen_rowid: state.last_seen_rowid,
            last_seen_date_read: state.last_seen_date_read,
            last_seen_date_edited: state.last_seen_date_edited,
            last_seen_date_retracted: state.last_seen_date_retracted,
        };
        match watcher::poll_and_record(
            &chat_db_path,
            cursor,
            phone_filter.as_deref(),
            &degraded,
            &observed,
        ) {
            Ok((events, next_cursor)) => {
                for event in &events {
                    log_event(event);

                    // Outbound read receipt: fire only on true inbound text
                    // or attachment events. Tapbacks, edits, unsends, and
                    // read-receipts themselves shouldn't trigger us marking
                    // something "read."
                    if let Some(phone) = read_receipt_target(event) {
                        dispatch_read_receipt(phone, bluebubbles_client.clone());
                    }

                    router.forward(event).await;
                }

                let moved = next_cursor.last_seen_rowid != state.last_seen_rowid
                    || next_cursor.last_seen_date_read != state.last_seen_date_read
                    || next_cursor.last_seen_date_edited != state.last_seen_date_edited
                    || next_cursor.last_seen_date_retracted != state.last_seen_date_retracted;
                if moved {
                    state.last_seen_rowid = next_cursor.last_seen_rowid;
                    state.last_seen_date_read = next_cursor.last_seen_date_read;
                    state.last_seen_date_edited = next_cursor.last_seen_date_edited;
                    state.last_seen_date_retracted = next_cursor.last_seen_date_retracted;
                    if let Err(e) = state.save(&state_path) {
                        error!(error = %e, "Failed to save state");
                    }
                }
            }
            Err(e) => {
                warn!(error = %e, "Failed to poll chat.db");
            }
        }

        // Sleep or bail if shutdown fires.
        tokio::select! {
            _ = tokio::time::sleep(inbound_interval) => {}
            _ = shutdown.wait() => break,
        }
    }

    // Graceful shutdown: flush in-flight sends with a bounded timeout,
    // persist state, then exit 0.
    info!("Draining in-flight work (5s timeout)");
    if let Some(w) = worker.as_ref() {
        w.drain(Duration::from_secs(5)).await;
    }
    if let Some(h) = worker_handle {
        h.abort();
        let _ = h.await;
    }
    if let Err(e) = state.save(&state_path) {
        error!(error = %e, "Failed to save state on shutdown");
    } else {
        info!("State saved; exiting cleanly");
    }
    Ok(())
}

/// Fire-and-forget: mark a 1:1 conversation as read on Mac side so the
/// remote party sees "Read." When BlueBubbles is configured we hit BB's
/// private-API `mark_read` (no Messages.app activation, no focus theft);
/// otherwise we fall back to opening `imessage://` via osascript, which
/// brings Messages.app to the foreground as a side effect. See PRD
/// `bridge-bluebubbles-routing` §6 W1.
fn dispatch_read_receipt(phone: String, bluebubbles: Option<Arc<BlueBubblesClient>>) {
    if let Some(bb) = bluebubbles {
        let chat_guid = bluebubbles::one_to_one_chat_guid(&phone);
        tokio::spawn(async move {
            match tokio::time::timeout(Duration::from_secs(5), bb.mark_read(&chat_guid)).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => warn!(
                    chat_guid = %chat_guid,
                    error = %e,
                    "BlueBubbles mark_read failed"
                ),
                Err(_) => warn!(
                    chat_guid = %chat_guid,
                    "BlueBubbles mark_read timed out after 5s"
                ),
            }
        });
    } else {
        tokio::task::spawn_blocking(move || {
            let _ = presence::send_read_receipt(&phone);
        });
    }
}

/// Choose whether an inbound event should trigger us marking the sender's
/// thread as read. Messages and attachments yes; metadata-style events
/// (tapbacks, edits, unsends, receipts themselves) no.
fn read_receipt_target(event: &InboundEvent) -> Option<String> {
    match event {
        InboundEvent::Message(m) => Some(m.phone.clone()),
        InboundEvent::Attachment(a) => Some(a.phone.clone()),
        _ => None,
    }
}

fn log_event(event: &InboundEvent) {
    match event {
        InboundEvent::Message(m) => info!(
            rowid = m.rowid,
            phone = %m.phone,
            text = %m.text,
            imessage = m.is_imessage,
            reply = m.reply_to.is_some(),
            effect = m.effect.as_ref().map(|e| e.id.as_str()).unwrap_or(""),
            "Inbound message"
        ),
        InboundEvent::Tapback(t) => info!(
            rowid = t.rowid,
            phone = %t.phone,
            reaction = %t.reaction,
            action = %t.action,
            target = %t.target_message_id,
            "Inbound tapback"
        ),
        InboundEvent::Attachment(a) => info!(
            rowid = a.rowid,
            phone = %a.phone,
            count = a.attachments.len(),
            "Inbound attachment"
        ),
        InboundEvent::ReadReceipt(r) => info!(
            rowid = r.rowid,
            phone = %r.phone,
            target = %r.target_message_id,
            "Read receipt"
        ),
        InboundEvent::Edited(e) => info!(
            rowid = e.rowid,
            phone = %e.phone,
            target = %e.target_message_id,
            "Message edited"
        ),
        InboundEvent::Unsent(u) => info!(
            rowid = u.rowid,
            phone = %u.phone,
            target = %u.target_message_id,
            "Message unsent"
        ),
    }
}

/// Listens for SIGTERM / SIGINT and triggers the shutdown token.
fn spawn_signal_listener(shutdown: ShutdownToken) {
    tokio::spawn(async move {
        let mut term = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "Failed to install SIGTERM handler");
                return;
            }
        };
        let mut int = match signal(SignalKind::interrupt()) {
            Ok(s) => s,
            Err(e) => {
                warn!(error = %e, "Failed to install SIGINT handler");
                return;
            }
        };
        tokio::select! {
            _ = term.recv() => info!("SIGTERM received"),
            _ = int.recv() => info!("SIGINT received"),
        }
        shutdown.trigger();
    });
}

/// Logs version, config, chat.db, webhook, and Supabase reachability. Any
/// hard failure returns Err so launchd restarts the process and the reason
/// is recorded in bridge.log.
async fn startup_banner(
    config: &Config,
    chat_db_path: &Path,
    state_path: &Path,
) -> anyhow::Result<()> {
    info!(
        version = VERSION,
        chat_db = %chat_db_path.display(),
        state_file = %state_path.display(),
        app_count = config.apps.len(),
        supabase_enabled = config.supabase.is_some(),
        http = %format!("{}:{}", config.server.host, config.server.port),
        "=== Bridge starting ==="
    );

    // chat.db readable. SQLite returns "unable to open database file" when
    // Full Disk Access is denied, which is the single most common cause of
    // a fresh install failing — call it out explicitly so the operator
    // doesn't have to decode an opaque error.
    if !chat_db_path.exists() {
        anyhow::bail!(
            "chat.db not found at {}. On a typical macOS install this means \
             Full Disk Access has not been granted to the Bridge binary. \
             Open System Settings → Privacy & Security → Full Disk Access \
             and add `~/.bridge/bin/bridge` (or the path to your local-dev \
             build), then restart Bridge.",
            chat_db_path.display()
        );
    }
    match watcher::get_max_rowid(chat_db_path) {
        Ok(max) => info!(max_rowid = max, "chat.db readable"),
        Err(e) => {
            let msg = e.to_string().to_lowercase();
            if msg.contains("unable to open database file")
                || msg.contains("permission denied")
                || msg.contains("authorization denied")
            {
                anyhow::bail!(
                    "chat.db at {} could not be opened — this almost always \
                     means Full Disk Access has not been granted to the Bridge \
                     binary. Open System Settings → Privacy & Security → Full \
                     Disk Access and add `~/.bridge/bin/bridge` (or the path \
                     to your local-dev build), then restart Bridge. \
                     Underlying error: {}",
                    chat_db_path.display(),
                    e
                );
            }
            anyhow::bail!("chat.db unreadable: {}", e);
        }
    }

    let check_client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_else(|_| Client::new());

    // Webhook reachability — one HEAD per app. Failure is logged as a
    // warning but does NOT abort startup, because many webhook endpoints
    // 404/405 on HEAD even when healthy.
    for app in &config.apps {
        match check_client.head(&app.webhook_url).send().await {
            Ok(resp) => info!(
                app = %app.name,
                url = %app.webhook_url,
                status = %resp.status(),
                "Webhook reachable"
            ),
            Err(e) => warn!(
                app = %app.name,
                url = %app.webhook_url,
                error = %e,
                "Webhook unreachable at startup (will still try to forward)"
            ),
        }
    }

    // Supabase connectivity. If configured but unreachable, bail so the
    // operator sees a loud error in bridge.log before launchd restarts us.
    if let Some(ref sb) = config.supabase {
        let url = format!("{}/rest/v1/messages?select=id&limit=1", sb.url);
        match check_client
            .get(&url)
            .header("apikey", &sb.service_role_key)
            .header("Authorization", format!("Bearer {}", sb.service_role_key))
            .send()
            .await
        {
            Ok(resp) => {
                let status = resp.status();
                if status.is_success() {
                    info!(status = %status, "Supabase reachable");
                } else if status.as_u16() == 401 || status.as_u16() == 403 {
                    anyhow::bail!("Supabase auth rejected: {}", status);
                } else {
                    warn!(status = %status, "Supabase returned non-success on startup check");
                }
            }
            Err(e) => anyhow::bail!("Supabase unreachable: {}", e),
        }
    }

    Ok(())
}

fn find_config_path() -> anyhow::Result<PathBuf> {
    let local = PathBuf::from("bridge.toml");
    if local.exists() {
        return Ok(local);
    }

    if let Some(home) = dirs::home_dir() {
        let home_config = home.join(".bridge").join("bridge.toml");
        if home_config.exists() {
            return Ok(home_config);
        }
    }

    anyhow::bail!(
        "Config not found. Create bridge.toml in the current directory or at ~/.bridge/bridge.toml"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// W1 — when BlueBubbles is configured, an inbound message's read
    /// receipt routes through `bb.mark_read` (no Messages.app activation).
    #[tokio::test]
    async fn dispatch_read_receipt_uses_bluebubbles_when_configured() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/chat/iMessage;-;+18005551212/read"))
            .and(query_param("password", "test-pw"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(r#"{"message":"Successfully marked chat as read!"}"#),
            )
            .expect(1)
            .mount(&server)
            .await;

        let bb = Arc::new(BlueBubblesClient::new_for_test(server.uri(), "test-pw"));
        dispatch_read_receipt("+18005551212".to_string(), Some(bb));

        // The dispatch is fire-and-forget, so wait until the spawned task
        // lands the BB call (or fail the test after a generous wall).
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let reqs = server.received_requests().await.unwrap();
            if !reqs.is_empty() {
                assert_eq!(reqs.len(), 1, "expected exactly one BB call");
                break;
            }
            if Instant::now() >= deadline {
                panic!("BB mark_read was never invoked within 2s");
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        // Mock::expect(1) is verified on server drop.
    }

    /// W1 — when BlueBubbles is not configured, dispatch must NOT touch
    /// any BB endpoint. (Falls back to presence::send_read_receipt, which
    /// shells out to osascript; we don't run that branch in the test.)
    #[tokio::test]
    async fn dispatch_read_receipt_skips_bluebubbles_when_unconfigured() {
        let server = MockServer::start().await;
        // Any BB call would be unexpected — wiremock returns 404 by default
        // for unmatched requests, so we just assert nothing landed.
        let _ = server; // keep alive for lifetime symmetry; unused below

        // No BB client → no BB call.
        // We can't easily assert "no Command spawn" without intercepting
        // std::process::Command, but the if/else in dispatch_read_receipt
        // is structural: if bluebubbles is None, the BB branch can't run.
        // Just verify the function returns immediately without panicking.
        let start = Instant::now();
        dispatch_read_receipt("+18005551212".to_string(), None);
        assert!(
            start.elapsed() < Duration::from_millis(100),
            "dispatch_read_receipt should be fire-and-forget"
        );
        // Give any rogue background task a moment to surface.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    /// W1 — read_receipt_target filtering is unchanged: tapbacks, edits,
    /// unsends, and read receipts themselves don't trigger any path.
    #[test]
    fn read_receipt_target_only_fires_for_messages_and_attachments() {
        use watcher::{
            InboundAttachment, InboundEdited, InboundMessage, InboundReadReceipt,
            InboundTapback, InboundUnsent,
        };

        let msg = InboundEvent::Message(InboundMessage {
            rowid: 1,
            phone: "+1".into(),
            text: "hi".into(),
            timestamp_unix: 0,
            is_imessage: true,
            reply_to: None,
            effect: None,
        });
        assert_eq!(read_receipt_target(&msg), Some("+1".to_string()));

        let att = InboundEvent::Attachment(InboundAttachment {
            rowid: 2,
            phone: "+2".into(),
            text: String::new(),
            attachments: vec![],
        });
        assert_eq!(read_receipt_target(&att), Some("+2".to_string()));

        let tap = InboundEvent::Tapback(InboundTapback {
            rowid: 3,
            phone: "+3".into(),
            reaction: "loved".into(),
            action: "added".into(),
            target_message_id: "x".into(),
        });
        assert_eq!(read_receipt_target(&tap), None);

        let rr = InboundEvent::ReadReceipt(InboundReadReceipt {
            rowid: 4,
            phone: "+4".into(),
            target_message_id: "x".into(),
        });
        assert_eq!(read_receipt_target(&rr), None);

        let ed = InboundEvent::Edited(InboundEdited {
            rowid: 5,
            phone: "+5".into(),
            target_message_id: "x".into(),
            new_text: "edited".into(),
        });
        assert_eq!(read_receipt_target(&ed), None);

        let un = InboundEvent::Unsent(InboundUnsent {
            rowid: 6,
            phone: "+6".into(),
            target_message_id: "x".into(),
        });
        assert_eq!(read_receipt_target(&un), None);
    }
}
