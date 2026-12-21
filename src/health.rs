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
    records: BTreeMap<String, Arc<Mutex<Record>>>,
}
#[derive(Debug)]
struct Record { status: ServerStatus, tools: Vec<Tool> }
fn now_ms() -> u64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64 }

impl Health {
    pub fn new(config: &Config) -> Self {
        Self { records: config.servers.iter().map(|server| (server.name.clone(), Self::record(server))).collect() }
    }
    fn record(server: &ServerConfig) -> Arc<Mutex<Record>> {
        Arc::new(Mutex::new(Record { status: ServerStatus { name: server.name.clone(), transport: server.transport.label(),
                enabled: server.enabled, status: if server.enabled { Availability::Unchecked } else { Availability::Disabled },
                checked_at_ms: None, latency_ms: None, total_tools: None, permitted_tools: None,
                source: None, error_code: None }, tools: vec![] }))
    }
    /// Share unchanged backend observations across config revisions without leaking data from a revoked generation.
    pub fn reconfigured(&self, before: &Config, after: &Config, reset: Option<&str>) -> Self {
        Self { records: after.servers.iter().map(|server| {
            let shared = if reset != Some(server.name.as_str()) && before.servers.iter().any(|s| s.same_connection(server)) {
                self.records.get(&server.name).cloned()
            } else { None };
            let record = shared.unwrap_or_else(|| Self::record(server));
            { let mut r = record.lock().unwrap_or_else(|e| e.into_inner());
                if r.status.total_tools.is_some() { r.status.permitted_tools = Some(r.tools.iter().filter(|t| server.permits(&t.name)).count()); }
            }
            (server.name.clone(), record)
        }).collect() }
    }
    fn lock(&self, name: &str) -> Option<std::sync::MutexGuard<'_, Record>> {
        Some(self.records.get(name)?.lock().unwrap_or_else(|e| e.into_inner()))
    }
    pub fn all(&self) -> Vec<ServerStatus> { self.records.keys().filter_map(|name| self.get(name)).collect() }
    pub fn get(&self, name: &str) -> Option<ServerStatus> { self.lock(name).map(|r| r.status.clone()) }
    pub fn get_for(&self, server: &ServerConfig) -> Option<ServerStatus> {
        let r = self.lock(&server.name)?;
        let mut status = r.status.clone();
        if status.total_tools.is_some() { status.permitted_tools = Some(r.tools.iter().filter(|t| server.permits(&t.name)).count()); }
        Some(status)
    }
    pub fn all_for(&self, config: &Config) -> Vec<ServerStatus> {
        config.servers.iter().filter_map(|s| self.get_for(s)).collect()
    }
    pub fn cached_tools(&self, name: &str) -> Option<Vec<Tool>> {
        let r = self.lock(name)?;
        if r.status.total_tools.is_some() { Some(r.tools.clone()) } else { None }
    }
    /// Admin inventory includes denied tools, but never executes them; paginate in management.
    pub fn tools(&self, server: &ServerConfig, offset: usize, limit: usize) -> Option<Value> {
        let r = self.lock(&server.name)?;
        let total = r.tools.len();
        let items: Vec<_> = r.tools.iter().skip(offset).take(limit.clamp(1,100)).map(|t| json!({
            "name":t.name,"alias":catalog::public_alias(&server.name,&t.name),"description":t.description,
            "inputSchema":&*t.input_schema,"outputSchema":t.output_schema.as_deref(),"permitted":server.permits(&t.name),
        })).collect();
        let mut status = r.status.clone();
        if status.total_tools.is_some() { status.permitted_tools = Some(r.tools.iter().filter(|t| server.permits(&t.name)).count()); }
        Some(json!({"server":server.name,"status":status,"total":total,"offset":offset,
            "next_offset": if offset.saturating_add(items.len()) < total {Some(offset+items.len())} else {None},
            "tools":items}))
    }
    pub fn observed(&self, server: &ServerConfig, result: Option<(u64, Vec<Tool>)>, code: &'static str, source: &'static str) {
        let Some(mut record) = self.lock(&server.name) else { return };
        let Record { status: r, tools: cached } = &mut *record;
        if !r.enabled || (source != "probe" && (r.status == Availability::Checking || r.source == Some("probe"))) { return; }
        r.checked_at_ms = Some(now_ms());
        r.source = Some(source);
        if let Some((latency_ms, tools)) = result {
            r.status = Availability::Available;
            r.latency_ms = Some(latency_ms);
            r.total_tools = Some(tools.len());
            r.permitted_tools = Some(tools.iter().filter(|t| server.permits(&t.name)).count());
            r.error_code = None;
            *cached = tools;
        } else {
            r.status = Availability::Unavailable;
            r.latency_ms = None;
            r.total_tools = None;
            r.permitted_tools = None;
            r.error_code = Some(code);
            cached.clear();
        }
    }
    pub async fn probe(&self, server: &ServerConfig, config: &Config, ct: &CancellationToken) -> Option<ServerStatus> {
        {
            let mut entry = self.lock(&server.name)?;
            let record = &mut entry.status;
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
            Err(e) => self.observed(server, None, backend::error_code(&e), "probe"),
        }
        guard.done = true;
        self.get(&server.name)
    }
}
struct ProbeGuard<'a> { health: &'a Health, name: String, done: bool }
impl Drop for ProbeGuard<'_> {
    fn drop(&mut self) {
        if self.done { return; }
        if let Some(mut r) = self.health.lock(&self.name) {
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unchanged_records_share_observations_but_restarts_isolate() {
        let cfg: Config = serde_yaml::from_str("servers:\n  - name: test\n    connection:\n      transport: stdio\n      command: test").unwrap();
        let h = Health::new(&cfg);
        h.observed(&cfg.servers[0], Some((4, vec![])), "", "session");
        let unchanged = h.reconfigured(&cfg, &cfg, None);
        let restarted = h.reconfigured(&cfg, &cfg, Some("test"));
        assert_eq!(unchanged.get("test").unwrap().status, Availability::Available);
        assert_eq!(restarted.get("test").unwrap().status, Availability::Unchecked);
        h.observed(&cfg.servers[0], None, "FAILED", "session");
        assert_eq!(unchanged.get("test").unwrap().status, Availability::Unavailable);
        assert_eq!(restarted.get("test").unwrap().status, Availability::Unchecked);
    }
}
