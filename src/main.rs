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
    ensure!(!snapshot.config.gateway.default_session_deny || token.is_some(),
        "strict phase mode requires the management bearer token environment variable");
    if let Some(value) = &token { ensure!(value.len() >= 24, "management bearer token must contain at least 24 characters"); }
    else { tracing::warn!("management API disabled: set the configured token environment variable"); }
    let app = management::router(Management::new(store.clone(), token));
    let shutdown = CancellationToken::new();
    let data_token: Option<Arc<str>> = match &snapshot.config.gateway.data_token_env {
        _ if snapshot.config.gateway.transport == FrontTransport::Stdio => None,
        Some(name) => {
            let value = std::env::var(name).context("configured data token environment variable missing")?;
            ensure!(value.len() >= 24, "data token must contain at least 24 characters");
            ensure!(std::env::var(&snapshot.config.gateway.management_token_env).ok().as_ref() != Some(&value),"admin and data tokens must differ");
            Some(Arc::from(value))
        },
        None => None
    };
    let poller = tokio::spawn(muxivra::health::poll(store.clone(), shutdown.child_token()));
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
            let data = axum::Router::new().route_service("/mcp",service)
                .route_layer(axum::middleware::from_fn_with_state(data_token,management::data_guard));
            let app = app.merge(data);
            let shutdown_store = store.clone();
            axum::serve(listener,app).with_graceful_shutdown(async move {
                let _ = tokio::signal::ctrl_c().await;
                shutdown_store.stop_all();
                shutdown.cancel();
            }).await?;
        }
        FrontTransport::Stdio => {
            let token = shutdown.clone();
            let web = tokio::spawn(async move {
                axum::serve(listener,app).with_graceful_shutdown(token.cancelled_owned()).await
            });
            let gateway = Gateway::new(store.clone()).serve_with_ct(stdio(), shutdown.child_token()).await.context("stdio MCP connection")?;
            tokio::select! {
                result = gateway.waiting() => { result?; }
                _ = tokio::signal::ctrl_c() => {}
            }
            store.stop_all();
            shutdown.cancel();
            web.await??;
        }
    }
    poller.abort();
    Ok(())
}
