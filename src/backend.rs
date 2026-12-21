use anyhow::{Context, Result, anyhow};
use rmcp::{
    RoleClient, RoleServer, ServiceExt, ClientHandler,
    model::{ClientCapabilities, ClientConfig, Implementation, ProtocolVersion, Tool},
    service::{RunningService, NotificationContext, Peer},
    transport::{TokioChildProcess, StreamableHttpClientTransport,
        streamable_http_client::{StreamableHttpClientTransportConfig, StreamableHttpError}},
};
use std::{time::{Duration, Instant}, sync::{Arc, atomic::{AtomicU64, Ordering}}};
use tokio_util::sync::CancellationToken;
use tokio::{io, process::Command, time::timeout};

use crate::config::{BackendTransport, ServerConfig};

#[derive(Debug)]
struct Diagnostic(&'static str);
impl std::fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(self.0) }
}
impl std::error::Error for Diagnostic {}
pub fn error_code(e: &anyhow::Error) -> &'static str {
    e.downcast_ref::<Diagnostic>().map(|d| d.0).unwrap_or("MCP_DISCOVERY_FAILED")
}

pub type BackendClient = RunningService<RoleClient, Upstream>;
#[derive(Clone)]
pub struct Upstream {
    catalog_epoch: Arc<AtomicU64>,
    downstream: Option<Peer<RoleServer>>,
}
impl Upstream {
    pub fn catalog_epoch(&self) -> u64 { self.catalog_epoch.load(Ordering::Acquire) }
}
impl ClientHandler for Upstream {
    fn get_info(&self) -> ClientConfig { client_info() }
    async fn on_tool_list_changed(&self, _context: NotificationContext<RoleClient>) {
        self.catalog_epoch.fetch_add(1, Ordering::AcqRel);
        if let Some(peer) = &self.downstream { let _ = peer.notify_tool_list_changed().await; }
    }
}

fn client_info() -> ClientConfig {
    let mut info = ClientConfig::new(ClientCapabilities::default(), Implementation::new("muxivra", env!("CARGO_PKG_VERSION")));
    info.protocol_version = ProtocolVersion::V_2025_11_25;
    info
}

/// One upstream connection per downstream session. No automatic application-level retry.
async fn connect(server: &ServerConfig, ct: CancellationToken, downstream: Option<Peer<RoleServer>>) -> Result<(BackendClient, Option<Instant>)> {
    let handler = Upstream { catalog_epoch: Arc::new(AtomicU64::new(0)), downstream };
    match &server.transport {
        BackendTransport::Stdio { command, args, cwd, env, inherit_env } => {
            let mut cmd = Command::new(command);
            cmd.args(args).kill_on_drop(true);
            if let Some(dir) = cwd { cmd.current_dir(dir); }
            // Only pass explicitly chosen environment variables, plus OS essentials.
            cmd.env_clear();
            for name in ["PATH", "Path", "HOME", "USERPROFILE", "SYSTEMROOT", "SystemRoot", "WINDIR", "TEMP", "TMP",
                         "APPDATA", "LOCALAPPDATA", "PATHEXT", "COMSPEC", "ComSpec", "LANG", "LC_ALL", "TMPDIR"] {
                if let Some(value) = std::env::var_os(name) { cmd.env(name, value); }
            }
            for name in inherit_env {
                if let Some(value) = std::env::var_os(name) { cmd.env(name, value); }
            }
            cmd.envs(env);
            // Do not let child processes retain the gateway's stderr/logfile handle.
            // Drain their separate pipe without logging untrusted output or blocking the child.
            let (transport, stderr) = TokioChildProcess::builder(cmd)
                .stderr(std::process::Stdio::piped()).spawn().context(Diagnostic("STDIO_SPAWN_FAILED"))?;
            if let Some(mut stderr) = stderr {
                let cancel = ct.clone();
                tokio::spawn(async move {
                    let mut sink = io::sink();
                    tokio::select! {
                        _ = cancel.cancelled() => {},
                        _ = io::copy(&mut stderr, &mut sink) => {},
                    }
                });
            }
            Ok((handler.serve_with_ct(transport, ct).await.context(Diagnostic("MCP_INITIALIZE_FAILED"))?, None))
        }
        BackendTransport::Http { url, bearer_token_env, oauth } => {
            let http = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never()).build()?;
            let mut expires_at = None;
            let token = if let Some(token_env) = bearer_token_env {
                Some(std::env::var(token_env).context(Diagnostic("TOKEN_ENV_MISSING"))?)
            } else if let Some(oauth) = oauth {
                let client_id = std::env::var(&oauth.client_id_env).context(Diagnostic("OAUTH_CLIENT_ID_MISSING"))?;
                let secret = std::env::var(&oauth.client_secret_env).context(Diagnostic("OAUTH_CLIENT_SECRET_MISSING"))?;
                let mut form = vec![("grant_type", "client_credentials")];
                if let Some(v) = &oauth.scope { form.push(("scope", v.as_str())); }
                if let Some(v) = &oauth.resource { form.push(("resource", v.as_str())); }
                let body = { let mut encoder = url::form_urlencoded::Serializer::new(String::new()); encoder.extend_pairs(form); encoder.finish() };
                let response = http.post(&oauth.token_url).basic_auth(client_id, Some(secret))
                    .header("content-type", "application/x-www-form-urlencoded").body(body).send().await.context(Diagnostic("OAUTH_TOKEN_REQUEST_FAILED"))?.error_for_status().context(Diagnostic("OAUTH_TOKEN_REJECTED"))?;
                let data: serde_json::Value = serde_json::from_slice(&response.bytes().await?)?;
                anyhow::ensure!(data.get("token_type").and_then(|v| v.as_str()).is_some_and(|v| v.eq_ignore_ascii_case("bearer")), "OAuth endpoint did not return a bearer token");
                if let Some(seconds) = data.get("expires_in").and_then(|v| v.as_u64()) {
                    // Refresh by establishing a new stateless session before known expiry.
                    let margin = (seconds / 10).min(30);
                    expires_at = Instant::now().checked_add(Duration::from_secs(seconds.saturating_sub(margin)));
                }
                Some(data.get("access_token").and_then(|v| v.as_str()).context("OAuth response missing access_token")?.to_owned())
            } else { None };
            // rmcp otherwise replaces expired HTTP sessions and resends the original POST.
            // Recovery belongs to the gateway, only for a later explicit stateless request.
            let mut config = StreamableHttpClientTransportConfig::with_uri(url.clone())
                .reinit_on_expired_session(false);
            if let Some(token) = token {
                anyhow::ensure!(!token.is_empty(), "backend token is empty");
                config = config.auth_header(token);
            }
            let transport = StreamableHttpClientTransport::with_client(http, config);
            Ok((handler.serve_with_ct(transport, ct).await.context(Diagnostic("MCP_INITIALIZE_FAILED"))?, expires_at))
        }
    }
}

pub struct Discovered {
    pub client: BackendClient,
    pub tools: Vec<Tool>,
    pub catalog_epoch: u64,
    pub elapsed_ms: u64,
    pub cancellation: CancellationToken,
    pub expires_at: Option<Instant>,
}

pub async fn discover(server: &ServerConfig, limit: Duration, generation: &CancellationToken, downstream: Option<Peer<RoleServer>>) -> Result<Discovered> {
    let ct = generation.child_token();
    let guard = ct.clone().drop_guard();
    let start = Instant::now();
    let result = tokio::select! {
        _ = ct.cancelled() => Err(anyhow!(Diagnostic("MCP_STOPPED"))),
        result = timeout(limit, async {
        let (client,expires_at) = connect(server, ct.clone(), downstream).await?;
        let catalog_epoch = client.service().catalog_epoch();
        let tools = list_tools(&client).await?;
        Ok(Discovered { client, tools, catalog_epoch, elapsed_ms: start.elapsed().as_millis() as u64, cancellation: ct.clone(), expires_at })
        }) => result.map_err(|_| anyhow!(Diagnostic("MCP_DISCOVERY_TIMEOUT")))?,
    };
    if result.is_ok() { guard.disarm(); }
    result
}

pub async fn list_tools(client: &BackendClient) -> Result<Vec<Tool>> {
    if client.peer_info().is_some_and(|info| info.capabilities.tools.is_none()) { return Ok(vec![]); }
    let tools = client.list_all_tools().await.context(Diagnostic("MCP_TOOL_LIST_FAILED"))?;
    anyhow::ensure!(tools.len() <= 5000, "backend tool inventory exceeds the 5000-tool safety cap");
    Ok(tools)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    Rejected,
    Expired,
    Transport,
    Timeout,
    Protocol,
}

impl Failure {
    pub fn kind(self) -> &'static str {
        match self {
            Self::Rejected => "upstream_rejected",
            Self::Expired => "upstream_session_expired",
            Self::Transport => "upstream_transport_failed",
            Self::Timeout => "upstream_timeout",
            Self::Protocol => "upstream_protocol_failed",
        }
    }

    pub fn needs_new_connection(self, reconnect_stateless: bool) -> bool {
        self == Self::Expired || (reconnect_stateless && matches!(self, Self::Transport | Self::Timeout))
    }

    /// Report only a fixed classification; the upstream's error text and payload are untrusted.
    pub fn summary(self, reconnect_stateless: bool) -> &'static str {
        match self {
            Self::Rejected => "Upstream returned a JSON-RPC error. Review the operation before retrying.",
            Self::Expired if !reconnect_stateless => "Stateful upstream session expired; open a new gateway session. The call was not replayed.",
            Self::Expired => "Upstream session expired. The call was not replayed. A later request may reconnect.",
            Self::Timeout => "Backend timeout. Execution outcome may be unknown; verify before retrying.",
            Self::Transport => "Backend transport failed. Execution outcome may be unknown; verify before retrying.",
            Self::Protocol => "Backend response failed validation. Execution outcome may be unknown; verify before retrying.",
        }
    }
}

/// Expiry can be wrapped inside a ServiceError whose worker is still open.
pub fn classify_failure(error: &(dyn std::error::Error + 'static)) -> Failure {
    let mut source = Some(error);
    let mut failure = Failure::Protocol;
    while let Some(current) = source {
        if matches!(current.downcast_ref::<StreamableHttpError<reqwest::Error>>(),
                    Some(StreamableHttpError::SessionExpired)) {
            return Failure::Expired;
        }
        if let Some(error) = current.downcast_ref::<rmcp::ServiceError>() {
            use rmcp::ServiceError;
            match error {
                ServiceError::McpError(_) => return Failure::Rejected,
                ServiceError::TransportSend(_) | ServiceError::TransportClosed => failure = Failure::Transport,
                ServiceError::Timeout { .. } => failure = Failure::Timeout,
                _ => {}
            }
        }
        source = current.source();
    }
    failure
}

#[cfg(test)]
mod failure_tests {
    use super::*;
    use rmcp::ServiceError;

    #[test]
    fn upstream_application_rejections_do_not_invalidate_connections() {
        let error = ServiceError::McpError(rmcp::ErrorData::invalid_params("fixture diagnostic", None));
        let failure = classify_failure(&error);
        assert_eq!(failure, Failure::Rejected);
        assert!(!failure.needs_new_connection(true));
        assert!(!failure.summary(true).contains("fixture diagnostic"));
    }

    #[test]
    fn protocol_errors_are_distinct_from_terminal_transport_and_expiry() {
        assert_eq!(classify_failure(&ServiceError::UnexpectedResponse), Failure::Protocol);
        assert_eq!(classify_failure(&ServiceError::TransportClosed), Failure::Transport);
        let timeout = ServiceError::Timeout { timeout: Duration::from_secs(1) };
        assert_eq!(classify_failure(&timeout), Failure::Timeout);
        assert!(!Failure::Transport.needs_new_connection(false));
        assert!(Failure::Transport.needs_new_connection(true));
        assert!(Failure::Expired.needs_new_connection(false));
    }
}
