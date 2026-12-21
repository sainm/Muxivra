use anyhow::{Context, Result, anyhow};
use rmcp::{
    RoleClient, ServiceExt,
    model::{ClientCapabilities, ClientConfig, Implementation, ProtocolVersion, Tool},
    service::RunningService,
    transport::{TokioChildProcess, StreamableHttpClientTransport,
        streamable_http_client::StreamableHttpClientTransportConfig},
};
use std::time::{Duration, Instant};
use tokio::{process::Command, time::timeout};

use crate::config::{BackendTransport, ServerConfig};

pub type BackendClient = RunningService<RoleClient, ClientConfig>;

fn client_info() -> ClientConfig {
    let mut info = ClientConfig::new(ClientCapabilities::default(), Implementation::new("muxivra", env!("CARGO_PKG_VERSION")));
    info.protocol_version = ProtocolVersion::V_2025_11_25;
    info
}

/// One upstream connection per downstream session. No automatic application-level retry.
pub async fn connect(server: &ServerConfig) -> Result<BackendClient> {
    match &server.transport {
        BackendTransport::Stdio { command, args, cwd, env, inherit_env } => {
            let mut cmd = Command::new(command);
            cmd.args(args);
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
            Ok(client_info().serve(transport).await.context("MCP initialization")?)
        }
        BackendTransport::Http { url, bearer_token_env } => {
            if let Some(token_env) = bearer_token_env {
                let token = std::env::var(token_env).context("backend token environment variable is not set")?;
                if token.is_empty() { return Err(anyhow!("backend token is empty")); }
                let config = StreamableHttpClientTransportConfig::with_uri(url.clone()).auth_header(token);
                let transport = StreamableHttpClientTransport::with_client(reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build()?, config);
                Ok(client_info().serve(transport).await.context("MCP initialization")?)
            } else {
                let transport = StreamableHttpClientTransport::from_uri(url.clone());
                Ok(client_info().serve(transport).await.context("MCP initialization")?)
            }
        }
    }
}

pub struct Discovered {
    pub client: BackendClient,
    pub tools: Vec<Tool>,
    pub elapsed_ms: u64,
}

pub async fn discover(server: &ServerConfig, limit: Duration) -> Result<Discovered> {
    let start = Instant::now();
    timeout(limit, async {
        let client = connect(server).await?;
        let tools = client.list_all_tools().await.context("MCP tools/list")?;
        Ok(Discovered { client, tools, elapsed_ms: start.elapsed().as_millis() as u64 })
    }).await.map_err(|_| anyhow!("MCP handshake or tools/list timed out"))?
}
