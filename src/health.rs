use crate::{backend, catalog, config::{BackendTransport, Config, ServerConfig}, store::{ConfigStore, Snapshot}};
use futures::{stream, StreamExt};
use rmcp::model::Tool;
use serde::Serialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::{Mutex, Arc}, time::{SystemTime, UNIX_EPOCH, Duration}};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Availability { Disabled, Unchecked, Checking, Available, Unavailable }

#[derive(Debug, Clone, Serialize)]
pub struct ServerStatus {
    pub name: String,
    pub transport: &'static str,
    pub enabled: bool,
    pub status: Availability,
    pub checked_at_ms: Option<u64>,
    pub latency_ms: Option<u64>,
    pub total_tools: Option<usize>,
    pub permitted_tools: Option<usize>,
    pub error_code: Option<&'static str>,
    pub source: Option<&'static str>,
}

#[derive(Debug)]
pub struct Health {
    records: Mutex<BTreeMap<String, Record>>,
}
#[derive(Debug)]
struct Record { status: ServerStatus, tools: Vec<Tool> }
fn now_ms() -> u64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64 }

impl Health {
    pub fn new(config: &Config) -> Self {
        Self { records: Mutex::new(config.servers.iter().map(|server| (
            server.name.clone(), Record { status: ServerStatus { name: server.name.clone(), transport: server.transport.label(),
                enabled: server.enabled, status: if server.enabled { Availability::Unchecked } else { Availability::Disabled },
                checked_at_ms: None, latency_ms: None, total_tools: None, permitted_tools: None,
                source: None, error_code: None }, tools: vec![] }
        )).collect()) }
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Record>> {
        self.records.lock().unwrap_or_else(|poison| poison.into_inner())
    }
    pub fn all(&self) -> Vec<ServerStatus> { self.lock().values().map(|r| r.status.clone()).collect() }
    pub fn get(&self, name: &str) -> Option<ServerStatus> { self.lock().get(name).map(|r| r.status.clone()) }
    /// Admin inventory includes denied tools, but never executes them; paginate in management.
    pub fn tools(&self, server: &ServerConfig, offset: usize, limit: usize) -> Option<Value> {
        let records = self.lock();
        let r = records.get(&server.name)?;
        let total = r.tools.len();
        let items: Vec<_> = r.tools.iter().skip(offset).take(limit.clamp(1,100)).map(|t| json!({
            "name":t.name,"alias":catalog::public_alias(&server.name,&t.name),"description":t.description,
            "inputSchema":&*t.input_schema,"outputSchema":t.output_schema.as_deref(),"permitted":server.permits(&t.name),
        })).collect();
        Some(json!({"server":server.name,"status":r.status,"total":total,"offset":offset,
            "next_offset": if offset.saturating_add(items.len()) < total {Some(offset+items.len())} else {None},
            "tools":items}))
    }
    pub fn observed(&self, server: &ServerConfig, result: Option<(u64, Vec<Tool>)>, code: &'static str, source: &'static str) {
        let mut records = self.lock();
        let Some(record) = records.get_mut(&server.name) else { return };
        let r = &mut record.status;
        if !r.enabled || (r.status == Availability::Checking && source != "probe") { return; }
        r.checked_at_ms = Some(now_ms());
        r.source = Some(source);
        if let Some((latency_ms, tools)) = result {
            r.status = Availability::Available;
            r.latency_ms = Some(latency_ms);
            r.total_tools = Some(tools.len());
            r.permitted_tools = Some(tools.iter().filter(|t| server.permits(&t.name)).count());
            r.error_code = None;
            record.tools = tools;
        } else {
            r.status = Availability::Unavailable;
            r.latency_ms = None;
            r.total_tools = None;
            r.permitted_tools = None;
            r.error_code = Some(code);
            record.tools.clear();
        }
    }
    pub async fn probe(&self, server: &ServerConfig, config: &Config, ct: &CancellationToken) -> Option<ServerStatus> {
        {
            let mut records = self.lock();
            let record = &mut records.get_mut(&server.name)?.status;
            if !server.enabled || record.status == Availability::Checking || ct.is_cancelled() { return Some(record.clone()); }
            record.status = Availability::Checking;
            record.error_code = None;
        }
        let mut guard = ProbeGuard { health: self, name: server.name.clone(), done: false };
        match backend::discover(server, config.connect_timeout(), ct, None).await {
            Ok(discovered) => {
                let elapsed = discovered.elapsed_ms;
                let _ = timeout(config.connect_timeout(), discovered.client.cancel()).await;
                self.observed(server, Some((elapsed, discovered.tools)), "", "probe");
            }
            Err(_) => self.observed(server, None, "MCP_DISCOVERY_FAILED", "probe"),
        }
        guard.done = true;
        self.get(&server.name)
    }
}
struct ProbeGuard<'a> { health: &'a Health, name: String, done: bool }
impl Drop for ProbeGuard<'_> {
    fn drop(&mut self) {
        if self.done { return; }
        if let Some(r) = self.health.lock().get_mut(&self.name) {
            if r.status.status == Availability::Checking {
                r.status.status = Availability::Unchecked;
                r.status.error_code = Some("CHECK_CANCELLED");
                r.status.source = Some("probe");
            }
        }
    }
}

pub async fn check_one(store: &ConfigStore, snapshot: &Snapshot, server: &ServerConfig) -> Option<ServerStatus> {
    let result = snapshot.health.probe(server, &snapshot.config, &snapshot.generations.get(&server.name)?.0).await;
    if let Some(status) = &result {
        store.audit.record("health_check", Some(&server.name), match status.status {
            Availability::Available => "available", Availability::Unavailable => "unavailable",
            Availability::Disabled => "disabled", _ => "pending",
        });
    }
    result
}

pub async fn check_all(store: Arc<ConfigStore>, snapshot: Snapshot, automatic: bool) -> Vec<ServerStatus> {
    let servers: Vec<_> = snapshot.config.servers.iter().filter(|s| s.enabled &&
        (!automatic || snapshot.config.gateway.probe_stdio || matches!(&s.transport, BackendTransport::Http { .. }))).cloned().collect();
    let tasks = stream::iter(servers).map(move |server| {
        let snapshot = snapshot.clone();
        let store = store.clone();
        async move { check_one(&store, &snapshot, &server).await }
    }).buffer_unordered(4);
    tasks.filter_map(|r| async { r }).collect().await
}

pub async fn poll(store: Arc<ConfigStore>, shutdown: CancellationToken) {
    let seconds = store.snapshot().config.gateway.health_interval_secs;
    if seconds == 0 { return; }
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(seconds)) => {}
        }
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = check_all(store.clone(), store.snapshot(), true) => {}
        }
    }
}
