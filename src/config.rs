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
}
impl Default for GatewayConfig {
    fn default() -> Self {
        Self { transport: FrontTransport::Http, listen: "127.0.0.1:8080".parse().expect("constant address"),
            management_token_env: "MUXIVRA_ADMIN_TOKEN".into(), connect_timeout_secs: 15, call_timeout_secs: 90 }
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
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub name: String,
    #[serde(default = "enabled_default")]
    pub enabled: bool,
    #[serde(default)]
    pub allow_all_tools: bool,
    #[serde(default)]
    pub allowed_tools: Vec<String>,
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
    },
}
impl BackendTransport {
    pub fn label(&self) -> &'static str {
        match self { Self::Stdio { .. } => "stdio", Self::Http { .. } => "http" }
    }
}
impl ServerConfig {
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
            ensure!(names.insert(n), "duplicate server: {n}");
            ensure!(!server.allow_all_tools || server.allowed_tools.is_empty(), "choose explicit allowed_tools or allow_all_tools for {n}");
            match &server.transport {
                BackendTransport::Stdio { command, .. } => ensure!(!command.trim().is_empty(), "missing command for {n}"),
                BackendTransport::Http { url, bearer_token_env } => {
                    let parsed = url::Url::parse(url).with_context(|| format!("invalid URL for {n}"))?;
                    ensure!(matches!(parsed.scheme(), "http" | "https") && parsed.host_str().is_some(), "HTTP(S) URL required for {n}");
                    ensure!(parsed.username().is_empty() && parsed.password().is_none() && parsed.fragment().is_none(), "credentials or fragment in URL are not permitted for {n}");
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
    fn refuse_non_loopback_and_http_credentials() {
        let c: Config = serde_yaml::from_str("gateway:\n  listen: '0.0.0.0:8080'").unwrap();
        assert!(c.validate().is_err());
        let c: Config = serde_yaml::from_str("servers:\n  - name: remote\n    connection:\n      transport: http\n      url: http://example.org/mcp\n      bearer_token_env: TOKEN").unwrap();
        assert!(c.validate().is_err());
    }
}
