use anyhow::{Context, Result, anyhow};
use rmcp::{
    RoleClient, RoleServer, ServiceExt, ClientHandler,
    model::{ClientCapabilities, ClientConfig, Implementation, ProtocolVersion, Tool},
    service::{RunningService, NotificationContext, Peer},
    transport::{TokioChildProcess, StreamableHttpClientTransport,
        streamable_http_client::StreamableHttpClientTransportConfig},
};
use std::{time::{Duration, Instant}, sync::{Arc, atomic::{AtomicBool, Ordering}}};
use tokio_util::sync::CancellationToken;
use tokio::{process::Command, time::timeout};

use crate::config::{BackendTransport, ServerConfig};

pub type BackendClient = RunningService<RoleClient, Upstream>;
#[derive(Clone)]
pub struct Upstream {
    dirty: Arc<AtomicBool>,
    downstream: Option<Peer<RoleServer>>,
}
impl Upstream {
    pub fn changed(&self) -> bool { self.dirty.swap(false, Ordering::AcqRel) }
}
impl ClientHandler for Upstream {
    fn get_info(&self) -> ClientConfig { client_info() }
    async fn on_tool_list_changed(&self, _context: NotificationContext<RoleClient>) {
        self.dirty.store(true, Ordering::Release);
        if let Some(peer) = &self.downstream { let _ = peer.notify_tool_list_changed().await; }
    }
}

fn client_info() -> ClientConfig {
    let mut info = ClientConfig::new(ClientCapabilities::default(), Implementation::new("muxivra", env!("CARGO_PKG_VERSION")));
    info.protocol_version = ProtocolVersion::V_2025_11_25;
    info
}

/// One upstream connection per downstream session. No automatic application-level retry.
async fn connect(server: &ServerConfig, ct: CancellationToken, downstream: Option<Peer<RoleServer>>) -> Result<BackendClient> {
    let handler = Upstream { dirty: Arc::new(AtomicBool::new(false)), downstream };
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
            let transport = TokioChildProcess::new(cmd).context("spawn stdio server")?;
            Ok(handler.serve_with_ct(transport, ct).await.context("MCP initialization")?)
        }
        BackendTransport::Http { url, bearer_token_env, oauth } => {
            let http = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build()?;
            let token = if let Some(token_env) = bearer_token_env {
                Some(std::env::var(token_env).context("backend token environment variable is not set")?)
            } else if let Some(oauth) = oauth {
                let client_id = std::env::var(&oauth.client_id_env).context("OAuth client ID not set")?;
                let secret = std::env::var(&oauth.client_secret_env).context("OAuth client secret not set")?;
                let mut form = vec![("grant_type", "client_credentials")];
                if let Some(v) = &oauth.scope { form.push(("scope", v.as_str())); }
                if let Some(v) = &oauth.resource { form.push(("resource", v.as_str())); }
                let body = { let mut encoder = url::form_urlencoded::Serializer::new(String::new()); encoder.extend_pairs(form); encoder.finish() };
                let response = http.post(&oauth.token_url).basic_auth(client_id, Some(secret))
                    .header("content-type", "application/x-www-form-urlencoded").body(body).send().await?.error_for_status()?;
                let data: serde_json::Value = serde_json::from_slice(&response.bytes().await?)?;
                anyhow::ensure!(data.get("token_type").and_then(|v| v.as_str()).is_some_and(|v| v.eq_ignore_ascii_case("bearer")), "OAuth endpoint did not return a bearer token");
                Some(data.get("access_token").and_then(|v| v.as_str()).context("OAuth response missing access_token")?.to_owned())
            } else { None };
            let mut config = StreamableHttpClientTransportConfig::with_uri(url.clone());
            if let Some(token) = token {
                anyhow::ensure!(!token.is_empty(), "backend token is empty");
                config = config.auth_header(token);
            }
            let transport = StreamableHttpClientTransport::with_client(http, config);
            Ok(handler.serve_with_ct(transport, ct).await.context("MCP initialization")?)
        }
    }
}

pub struct Discovered {
    pub client: BackendClient,
    pub tools: Vec<Tool>,
    pub elapsed_ms: u64,
}

pub async fn discover(server: &ServerConfig, limit: Duration, generation: &CancellationToken, downstream: Option<Peer<RoleServer>>) -> Result<Discovered> {
    let ct = generation.child_token();
    let guard = ct.clone().drop_guard();
    let start = Instant::now();
    let result = tokio::select! {
        _ = ct.cancelled() => Err(anyhow!("backend stopped")),
        result = timeout(limit, async {
        let client = connect(server, ct.clone(), downstream).await?;
        let tools = client.list_all_tools().await.context("MCP tools/list")?;
        Ok(Discovered { client, tools, elapsed_ms: start.elapsed().as_millis() as u64 })
        }) => result.map_err(|_| anyhow!("MCP handshake or tools/list timed out"))?,
    };
    if result.is_ok() { guard.disarm(); }
    result
}
