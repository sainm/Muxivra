use anyhow::{Context, Result, ensure};
use clap::Parser;
use muxivra::{config::{Config, FrontTransport}, gateway::Gateway, management::{self,Management}, store::ConfigStore};
use rmcp::{ServiceExt, transport::{stdio, streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager}}};
use std::{path::PathBuf, sync::Arc};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[derive(Parser, Debug)]
#[command(version, about = "Muxivra local MCP gateway")]
struct Args {
    /// Configuration file
    #[arg(short, long, default_value = "gateway.yaml")]
    config: PathBuf,
    /// Validate config without starting servers or opening sockets
    #[arg(long)]
    check: bool,
}
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "muxivra=info,rmcp=warn".into()))
        .init();
    let args = Args::parse();
    if args.check {
        let cfg = Config::load(&args.config)?;
        eprintln!("configuration valid: {} registered servers",cfg.servers.len());
        return Ok(());
    }
    let store = Arc::new(ConfigStore::load(&args.config)?);
    let snapshot = store.snapshot();
    let token = std::env::var(&snapshot.config.gateway.management_token_env).ok().filter(|s| !s.is_empty());
    if let Some(value) = &token { ensure!(value.len() >= 24, "management bearer token must contain at least 24 characters"); }
    else { tracing::warn!("management API disabled: set the configured token environment variable"); }
    let app = management::router(Management::new(store.clone(), token));
    let shutdown = CancellationToken::new();
    let listener = TcpListener::bind(snapshot.config.gateway.listen).await.context("bind local HTTP listener")?;
    tracing::info!(address = %listener.local_addr()?, mode = ?snapshot.config.gateway.transport, "Muxivra listening");
    match snapshot.config.gateway.transport {
        FrontTransport::Http => {
            let gateway_store = store.clone();
            let service = StreamableHttpService::new(
                move || Ok(Gateway::new(gateway_store.clone())),
                LocalSessionManager::default().into(),
                StreamableHttpServerConfig::default().with_legacy_session_mode(true)
                    .with_cancellation_token(shutdown.child_token()),
            );
            let app = app.route_service("/mcp",service);
            axum::serve(listener,app).with_graceful_shutdown(async move {
                let _ = tokio::signal::ctrl_c().await;
                shutdown.cancel();
            }).await?;
        }
        FrontTransport::Stdio => {
            let token = shutdown.clone();
            let web = tokio::spawn(async move {
                axum::serve(listener,app).with_graceful_shutdown(token.cancelled_owned()).await
            });
            let gateway = Gateway::new(store.clone()).serve(stdio()).await.context("stdio MCP connection")?;
            tokio::select! {
                result = gateway.waiting() => { result?; }
                _ = tokio::signal::ctrl_c() => {}
            }
            shutdown.cancel();
            web.await??;
        }
    }
    Ok(())
}
