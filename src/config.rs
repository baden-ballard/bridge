use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Debug, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub apps: Vec<AppConfig>,
    /// Legacy single-app support (still works, gets added to apps list)
    pub webhook: Option<WebhookConfig>,
    /// Supabase outbound polling (for apps that insert outbound into a DB)
    pub supabase: Option<SupabaseConfig>,
    #[serde(default)]
    pub filter: FilterConfig,
    #[serde(default)]
    pub polling: PollingConfig,
    #[serde(default)]
    pub paths: PathsConfig,
    /// Optional error-alerts webhook. When `webhook_url` is unset (here and
    /// via env), alerting is silently disabled — see `src/alerter.rs`.
    #[serde(default)]
    pub alerts: AlertsConfig,
    /// Optional BlueBubbles Server integration. Enables outbound group
    /// creation, tapbacks (`/react`), and typing indicators (`/typing`).
    /// Absent means the feature is disabled — `/react` and `/typing`
    /// return 503 and group-create falls back to GUI automation.
    pub bluebubbles: Option<BlueBubblesConfig>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct BlueBubblesConfig {
    /// Base URL of the BlueBubbles Server, e.g. `http://127.0.0.1:1234`.
    /// No trailing slash — the client appends `/api/v1/...` paths.
    pub server_url: String,
    /// Plain-text password from the BB Server's "Server Password" setting.
    /// Passed as `?password=<pw>` query param; BB v1.9.9 does not support
    /// header-based auth.
    pub password: String,
    /// Cap on outbound attachment size (bytes). Enforced before any BB
    /// call — URL fetches abort early, `path`/`base64` sources fail 413.
    /// Defaults to 100 MB to match BB's own practical upper bound.
    #[serde(default = "default_max_attachment_bytes")]
    pub max_attachment_bytes: u64,
}

fn default_max_attachment_bytes() -> u64 {
    104857600
}

#[derive(Debug, Deserialize, Default)]
pub struct AlertsConfig {
    /// Destination webhook for error alerts (Discord / Slack / ntfy /
    /// Pushover / custom relay). Overridden by `BRIDGE_ALERT_WEBHOOK_URL`.
    #[serde(default)]
    pub webhook_url: Option<String>,
    /// Short label for this Mac, rendered into every alert payload so a
    /// multi-Mac operator can tell *which* host raised the alert.
    /// Overridden by `BRIDGE_NODE_NAME`. Falls back to the system
    /// hostname, then to the literal string `"unknown"`.
    #[serde(default)]
    pub node_name: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ServerConfig {
    #[serde(default = "default_server_port")]
    pub port: u16,
    #[serde(default = "default_server_host")]
    pub host: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct AppConfig {
    pub name: String,
    pub webhook_url: String,
    #[serde(default)]
    pub auth_header: Option<String>,
    #[serde(default)]
    pub bypass_header: Option<String>,
    /// Optional phone filter — only forward messages from these numbers to this app
    #[serde(default)]
    pub phones: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
pub struct WebhookConfig {
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub auth_header: Option<String>,
    /// Shared secret for HMAC-signing outbound webhook forwards. When set
    /// (here or via `BRIDGE_WEBHOOK_SECRET`), Bridge adds an
    /// `X-Bridge-Signature` header to each forward.
    #[serde(default)]
    pub secret: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SupabaseConfig {
    pub url: String,
    pub service_role_key: String,
    /// Only poll outbound messages for these phone numbers
    #[serde(default)]
    pub phone_filter: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct FilterConfig {
    #[serde(default = "default_filter_mode")]
    pub mode: String,
    #[serde(default)]
    pub target_phone: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct PollingConfig {
    #[serde(default = "default_chat_db_interval")]
    pub chat_db_interval_ms: u64,
    #[serde(default = "default_supabase_interval")]
    pub supabase_interval_ms: u64,
}

#[derive(Debug, Deserialize)]
pub struct PathsConfig {
    #[serde(default = "default_chat_db_path")]
    pub chat_db: String,
    #[serde(default = "default_state_file")]
    pub state_file: String,
}

fn default_server_port() -> u16 {
    3847
}
fn default_server_host() -> String {
    "127.0.0.1".to_string()
}
fn default_filter_mode() -> String {
    "all".to_string()
}
fn default_chat_db_interval() -> u64 {
    2000
}
fn default_supabase_interval() -> u64 {
    3000
}
fn default_chat_db_path() -> String {
    let home = dirs::home_dir().unwrap_or_default();
    home.join("Library/Messages/chat.db")
        .to_string_lossy()
        .to_string()
}
fn default_state_file() -> String {
    let home = dirs::home_dir().unwrap_or_default();
    home.join(".bridge/state.json")
        .to_string_lossy()
        .to_string()
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            port: default_server_port(),
            host: default_server_host(),
        }
    }
}

impl Default for FilterConfig {
    fn default() -> Self {
        Self {
            mode: default_filter_mode(),
            target_phone: None,
        }
    }
}

impl Default for PollingConfig {
    fn default() -> Self {
        Self {
            chat_db_interval_ms: default_chat_db_interval(),
            supabase_interval_ms: default_supabase_interval(),
        }
    }
}

impl Default for PathsConfig {
    fn default() -> Self {
        Self {
            chat_db: default_chat_db_path(),
            state_file: default_state_file(),
        }
    }
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("Failed to read config at {}: {}", path.display(), e))?;
        let mut config: Config = toml::from_str(&content)?;

        // Convert legacy webhook config to an app entry. Only fires when the
        // legacy `[webhook]` block carries a url+auth_header; a `[webhook]`
        // section that only sets `secret` is a signing-config block and does
        // not define a destination.
        if let Some(ref wh) = config.webhook {
            if let (Some(url), Some(auth)) = (wh.url.clone(), wh.auth_header.clone()) {
                if !config.apps.iter().any(|a| a.webhook_url == url) {
                    config.apps.push(AppConfig {
                        name: "default".to_string(),
                        webhook_url: url,
                        auth_header: Some(auth),
                        bypass_header: None,
                        phones: config
                            .filter
                            .target_phone
                            .as_ref()
                            .map(|p| vec![p.clone()]),
                    });
                }
            }
        }

        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> anyhow::Result<()> {
        if self.apps.is_empty() {
            anyhow::bail!("At least one [[apps]] entry or [webhook] with url+auth_header must be configured");
        }
        Ok(())
    }

    /// Resolve the HMAC-signing secret for outbound webhook forwards.
    /// Env (`BRIDGE_WEBHOOK_SECRET`) wins over the config file; an empty env
    /// value is treated as unset.
    pub fn resolve_webhook_secret(&self) -> Option<String> {
        if let Ok(env_secret) = std::env::var("BRIDGE_WEBHOOK_SECRET") {
            if !env_secret.is_empty() {
                return Some(env_secret);
            }
        }
        self.webhook
            .as_ref()
            .and_then(|w| w.secret.clone())
            .filter(|s| !s.is_empty())
    }

    /// Resolve the alerts webhook URL. `BRIDGE_ALERT_WEBHOOK_URL` wins
    /// over the config file; an empty env value is treated as unset.
    /// Returns `None` when alerting should be disabled.
    pub fn resolve_alert_webhook_url(&self) -> Option<String> {
        if let Ok(env_url) = std::env::var("BRIDGE_ALERT_WEBHOOK_URL") {
            if !env_url.is_empty() {
                return Some(env_url);
            }
        }
        self.alerts
            .webhook_url
            .clone()
            .filter(|s| !s.is_empty())
    }

    /// Resolve the node name for alert payloads. Precedence:
    /// `BRIDGE_NODE_NAME` → TOML `[alerts].node_name` → system hostname →
    /// `"unknown"`. Always returns a non-empty string.
    pub fn resolve_node_name(&self) -> String {
        if let Ok(env_name) = std::env::var("BRIDGE_NODE_NAME") {
            if !env_name.is_empty() {
                return env_name;
            }
        }
        if let Some(name) = self.alerts.node_name.as_ref().filter(|s| !s.is_empty()) {
            return name.clone();
        }
        hostname::get()
            .ok()
            .and_then(|os| os.into_string().ok())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "unknown".to_string())
    }

    pub fn chat_db_path(&self) -> PathBuf {
        expand_tilde(&self.paths.chat_db)
    }

    pub fn state_file_path(&self) -> PathBuf {
        expand_tilde(&self.paths.state_file)
    }
}

fn expand_tilde(path: &str) -> PathBuf {
    if path.starts_with("~/") {
        if let Some(home) = dirs::home_dir() {
            return home.join(&path[2..]);
        }
    }
    PathBuf::from(path)
}
