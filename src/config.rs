use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::{collections::{BTreeMap, BTreeSet}, net::SocketAddr, path::{Path, PathBuf}, time::Duration};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub gateway: GatewayConfig,
    #[serde(default)]
    pub exposure: ExposureConfig,
    #[serde(default)]
    pub search: SearchConfig,
    #[serde(default)]
    pub servers: Vec<ServerConfig>,
}
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FrontTransport { Http, Stdio }
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct GatewayConfig {
    pub transport: FrontTransport,
    pub listen: SocketAddr,
    pub management_token_env: String,
    pub connect_timeout_secs: u64,
    pub call_timeout_secs: u64,
    /// Zero disables polling. Stdio polling is opt-in because startup may have side effects.
    pub health_interval_secs: u64,
    pub probe_stdio: bool,
    pub catalog_refresh_secs: u64,
    pub data_token_env: Option<String>,
    pub allow_unauthenticated_local: bool,
    /// Opt in to strict phase policy: deny until an administrator binds a task and policy version.
    pub default_session_deny: bool,
}
impl Default for GatewayConfig {
    fn default() -> Self {
        Self { transport: FrontTransport::Http, listen: "127.0.0.1:8080".parse().expect("constant address"),
            management_token_env: "MUXIVRA_ADMIN_TOKEN".into(), connect_timeout_secs: 15, call_timeout_secs: 90, health_interval_secs: 60, probe_stdio: false, catalog_refresh_secs: 30, data_token_env: Some("MUXIVRA_DATA_TOKEN".into()), allow_unauthenticated_local: false, default_session_deny: false }
    }
}
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExposureMode { Direct, Search, Hybrid }
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ExposureConfig {
    pub mode: ExposureMode,
    pub max_visible_tools: usize,
    pub pinned_tools: Vec<String>,
}
impl Default for ExposureConfig {
    fn default() -> Self { Self { mode: ExposureMode::Search, max_visible_tools: 32, pinned_tools: vec![] } }
}
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SearchConfig { pub top_k: usize }
impl Default for SearchConfig { fn default() -> Self { Self { top_k: 5 } } }
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub name: String,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
    #[serde(default)]
    pub allow_all_tools: bool,
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    #[serde(default)]
    pub allowed_resources: Vec<String>,
    #[serde(default)]
    pub allowed_prompts: Vec<String>,
    /// Opt in only when losing upstream session state is safe.
    #[serde(default)]
    pub reconnect_stateless: bool,
    #[serde(rename = "connection")]
    pub transport: BackendTransport,
}
fn enabled_default() -> bool { true }
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "transport", rename_all = "snake_case", deny_unknown_fields)]
pub enum BackendTransport {
    Stdio {
        command: String,
        #[serde(default)] args: Vec<String>,
        #[serde(default)] cwd: Option<PathBuf>,
        #[serde(default)] env: BTreeMap<String, String>,
        #[serde(default)] inherit_env: Vec<String>,
    },
    Http {
        url: String,
        #[serde(default)] bearer_token_env: Option<String>,
        #[serde(default)] oauth: Option<OAuthConfig>,
    },
}
/// Explicit OAuth client-credentials enrollment for machine-to-machine MCPs.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OAuthConfig {
    pub token_url: String,
    pub client_id_env: String,
    pub client_secret_env: String,
    #[serde(default)] pub scope: Option<String>,
    #[serde(default)] pub resource: Option<String>,
}
impl BackendTransport {
    pub fn label(&self) -> &'static str {
        match self { Self::Stdio { .. } => "stdio", Self::Http { .. } => "http" }
    }
}
impl ServerConfig {
    pub fn same_connection(&self, other: &Self) -> bool {
        self.name == other.name && self.enabled == other.enabled && self.transport == other.transport
    }
    pub fn has_permissions(&self) -> bool {
        self.enabled && (self.allow_all_tools || !self.allowed_tools.is_empty() || !self.allowed_resources.is_empty() || !self.allowed_prompts.is_empty())
    }
    pub fn permits(&self, original_name: &str) -> bool {
        self.enabled && (self.allow_all_tools || self.allowed_tools.iter().any(|n| n == original_name))
    }
}
impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let contents = std::fs::read_to_string(path).with_context(|| format!("read config {}", path.display()))?;
        let mut config: Self = serde_yaml::from_str(&contents).context("parse YAML config")?;
        let base = path.parent().unwrap_or_else(|| Path::new("."));
        for server in &mut config.servers {
            if let BackendTransport::Stdio { cwd: Some(cwd), .. } = &mut server.transport {
                if cwd.is_relative() { *cwd = base.join(&*cwd); }
            }
        }
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(self.gateway.listen.ip().is_loopback(), "MVP HTTP listener must bind to loopback");
        ensure!(self.gateway.listen.port() != 0, "listen port must not be zero");
        ensure!(!self.gateway.management_token_env.trim().is_empty(), "management_token_env must not be empty");
        ensure!(self.gateway.health_interval_secs == 0 || (5..=3600).contains(&self.gateway.health_interval_secs), "health interval must be zero or 5..=3600 seconds");
        ensure!((1..=3600).contains(&self.gateway.catalog_refresh_secs), "catalog refresh interval must be 1..=3600 seconds");
        ensure!(self.gateway.transport != FrontTransport::Http || self.gateway.data_token_env.is_some() || self.gateway.allow_unauthenticated_local, "HTTP requires a data token or explicit allow_unauthenticated_local");
        ensure!(!self.gateway.default_session_deny || self.gateway.transport != FrontTransport::Http || self.gateway.data_token_env.is_some(),
            "strict phase mode requires an HTTP data-plane token");
        if let Some(env) = &self.gateway.data_token_env { ensure!(!env.trim().is_empty(), "empty data token environment name"); }
        ensure!((1..=120).contains(&self.gateway.connect_timeout_secs), "connect timeout must be 1..=120 seconds");
        ensure!((1..=1800).contains(&self.gateway.call_timeout_secs), "call timeout must be 1..=1800 seconds");
        ensure!((1..=128).contains(&self.exposure.max_visible_tools), "visible tool limit must be 1..=128");
        ensure!((1..=20).contains(&self.search.top_k), "search top_k must be 1..=20");
        match self.exposure.mode {
            ExposureMode::Direct => ensure!(self.exposure.pinned_tools.is_empty(), "pins require hybrid mode"),
            ExposureMode::Search => {
                ensure!(self.exposure.max_visible_tools >= 3, "search mode needs at least three visible tools");
                ensure!(self.exposure.pinned_tools.is_empty(), "pins require hybrid mode");
            }
            ExposureMode::Hybrid => {
                ensure!(self.exposure.max_visible_tools >= 3, "hybrid mode needs at least three visible tools");
                ensure!(self.exposure.pinned_tools.len() <= self.exposure.max_visible_tools - 3, "pins exceed visible budget");
                let unique: BTreeSet<_> = self.exposure.pinned_tools.iter().collect();
                ensure!(unique.len() == self.exposure.pinned_tools.len(), "duplicate pinned tools");
            }
        }
        ensure!(self.servers.len() <= 64, "MVP supports at most 64 configured backends");
        let mut names = BTreeSet::new();
        for server in &self.servers {
            let n = &server.name;
            ensure!(!n.is_empty() && n.len() <= 24 && !n.contains("__")
                && n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
                "invalid server name (use 1..24 ASCII letters, digits, hyphens or underscores without double underscore)");
            ensure!(n != "check-all", "server name check-all is reserved");
            ensure!(names.insert(n), "duplicate server: {n}");
            ensure!(!server.allow_all_tools || server.allowed_tools.is_empty(), "choose explicit allowed_tools or allow_all_tools for {n}");
            match &server.transport {
                BackendTransport::Stdio { command, .. } => ensure!(!command.trim().is_empty(), "missing command for {n}"),
                BackendTransport::Http { url, bearer_token_env, oauth } => {
                    let parsed = url::Url::parse(url).with_context(|| format!("invalid URL for {n}"))?;
                    ensure!(matches!(parsed.scheme(), "http" | "https") && parsed.host_str().is_some(), "HTTP(S) URL required for {n}");
                    ensure!(parsed.username().is_empty() && parsed.password().is_none() && parsed.fragment().is_none(), "credentials or fragment in URL are not permitted for {n}");
                    ensure!(bearer_token_env.is_none() || oauth.is_none(), "choose bearer_token_env or oauth for {n}");
                    if let Some(oauth) = oauth {
                        let token_url = url::Url::parse(&oauth.token_url).context("invalid OAuth token URL")?;
                        ensure!(token_url.scheme() == "https" && token_url.host_str().is_some() && token_url.username().is_empty() && token_url.password().is_none() && token_url.fragment().is_none(), "OAuth token URL must be HTTPS without embedded credentials");
                        ensure!(parsed.scheme() == "https", "OAuth protected MCP must use HTTPS");
                        ensure!(!oauth.client_id_env.trim().is_empty() && !oauth.client_secret_env.trim().is_empty(), "OAuth environment names required");
                    }
                    if let Some(env) = bearer_token_env {
                        ensure!(!env.trim().is_empty(), "empty token environment variable for {n}");
                        let local = matches!(parsed.host_str(), Some("localhost" | "127.0.0.1" | "[::1]" | "::1"));
                        ensure!(parsed.scheme() == "https" || local, "bearer credentials require HTTPS or loopback for {n}");
                    }
                }
            }
        }
        for pin in &self.exposure.pinned_tools {
            if !pin.contains("__") { bail!("pinned tool must be a public alias: {pin}"); }
        }
        Ok(())
    }
    pub fn connect_timeout(&self) -> Duration { Duration::from_secs(self.gateway.connect_timeout_secs) }
    pub fn call_timeout(&self) -> Duration { Duration::from_secs(self.gateway.call_timeout_secs) }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn defaults_and_invalid_budget() {
        let mut c: Config = serde_yaml::from_str("{}").unwrap();
        assert!(c.validate().is_ok());
        c.exposure.max_visible_tools = 2;
        assert!(c.validate().is_err());
    }
    #[test]
    fn explicit_allowlist_and_disabled() {
        let mut c: Config = serde_yaml::from_str("servers:\n  - name: local\n    connection:\n      transport: stdio\n      command: tool\n    allowed_tools: [read]\n").unwrap();
        assert!(c.validate().is_ok());
        assert!(c.servers[0].permits("read"));
        assert!(!c.servers[0].permits("write"));
        c.servers[0].enabled = false;
        assert!(!c.servers[0].permits("read"));
    }
    #[test]
    fn strict_phase_http_requires_authenticated_data_plane() {
        let mut c: Config = serde_yaml::from_str("{}").unwrap();
        c.gateway.default_session_deny = true;
        c.gateway.allow_unauthenticated_local = true;
        c.gateway.data_token_env = None;
        assert!(c.validate().is_err());
        c.gateway.transport = FrontTransport::Stdio;
        assert!(c.validate().is_ok());
        c.gateway.transport = FrontTransport::Http;
        c.gateway.data_token_env = Some("MUXIVRA_DATA_TOKEN".into());
        assert!(c.validate().is_ok());
    }
    #[test]
    fn refuse_non_loopback_and_http_credentials() {
        let c: Config = serde_yaml::from_str("gateway:\n  listen: '0.0.0.0:8080'").unwrap();
        assert!(c.validate().is_err());
        let c: Config = serde_yaml::from_str("servers:\n  - name: remote\n    connection:\n      transport: http\n      url: http://example.org/mcp\n      bearer_token_env: TOKEN").unwrap();
        assert!(c.validate().is_err());
    }
}
