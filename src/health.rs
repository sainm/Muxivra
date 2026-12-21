use crate::{backend, config::{Config, ServerConfig}};
use serde::Serialize;
use std::{collections::BTreeMap, sync::Mutex, time::{SystemTime, UNIX_EPOCH}};
use tokio::time::timeout;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Availability { Disabled, Unchecked, Checking, Available, Unavailable }

#[derive(Debug, Clone, Serialize)]
pub struct ServerStatus {
    pub name: String,
    pub transport: &'static str,
    pub enabled: bool,
    pub status: Availability,
    /// Unix epoch milliseconds (UTC), when the last check completed.
    pub checked_at_ms: Option<u64>,
    pub latency_ms: Option<u64>,
    pub total_tools: Option<usize>,
    pub permitted_tools: Option<usize>,
    pub error_code: Option<&'static str>,
    pub source: Option<&'static str>,
}

#[derive(Debug)]
pub struct Health {
    records: Mutex<BTreeMap<String, ServerStatus>>,
}
fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}
impl Health {
    pub fn new(config: &Config) -> Self {
        Self { records: Mutex::new(config.servers.iter().map(|server| (
            server.name.clone(),
            ServerStatus { name: server.name.clone(), transport: server.transport.label(),
                enabled: server.enabled, status: if server.enabled { Availability::Unchecked } else { Availability::Disabled },
                checked_at_ms: None, latency_ms: None, total_tools: None, permitted_tools: None,
                source: None, error_code: None }
        )).collect()) }
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, ServerStatus>> {
        self.records.lock().unwrap_or_else(|poison| poison.into_inner())
    }
    pub fn all(&self) -> Vec<ServerStatus> { self.lock().values().cloned().collect() }
    pub fn get(&self, name: &str) -> Option<ServerStatus> { self.lock().get(name).cloned() }

    pub fn observed(&self, server: &ServerConfig, result: Option<(u64, usize, usize)>, code: &'static str, source: &'static str) {
        let mut records = self.lock();
        let Some(record) = records.get_mut(&server.name) else { return };
        if !record.enabled || (record.status == Availability::Checking && source != "probe") { return; }
        record.checked_at_ms = Some(now_ms());
        record.source = Some(source);
        if let Some((latency_ms, total_tools, permitted_tools)) = result {
            record.status = Availability::Available;
            record.latency_ms = Some(latency_ms);
            record.total_tools = Some(total_tools);
            record.permitted_tools = Some(permitted_tools);
            record.error_code = None;
        } else {
            record.status = Availability::Unavailable;
            record.latency_ms = None;
            record.total_tools = None;
            record.permitted_tools = None;
            record.error_code = Some(code);
        }
    }

    /// Active probe, separate from existing downstream sessions. No business tools are executed.
    /// Concurrent duplicate probes return the in-progress record.
    pub async fn probe(&self, server: &ServerConfig, config: &Config) -> Option<ServerStatus> {
        {
            let mut records = self.lock();
            let record = records.get_mut(&server.name)?;
            if !server.enabled || record.status == Availability::Checking { return Some(record.clone()); }
            record.status = Availability::Checking;
            record.error_code = None;
        }
        // Reset a cancelled/dropped HTTP request to Unchecked rather than leave Checking forever.
        let mut guard = ProbeGuard { health: self, name: server.name.clone(), done: false };
        match backend::discover(server, config.connect_timeout()).await {
            Ok(discovered) => {
                let total = discovered.tools.len();
                let permitted = discovered.tools.iter().filter(|t| server.permits(&t.name)).count();
                self.observed(server, Some((discovered.elapsed_ms, total, permitted)), "", "probe");
                let _ = timeout(config.connect_timeout(), discovered.client.cancel()).await;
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
            if r.status == Availability::Checking {
                r.status = Availability::Unchecked;
                r.error_code = Some("CHECK_CANCELLED");
                r.source = Some("probe");
            }
        }
    }
}
