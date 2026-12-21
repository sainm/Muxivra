use serde::Serialize;
use std::{collections::VecDeque, sync::Mutex, time::{SystemTime, UNIX_EPOCH}};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Serialize)]
pub struct Event {
    pub id: u64,
    pub timestamp_ms: u64,
    pub event: &'static str,
    pub server: Option<String>,
    pub outcome: &'static str,
}
pub struct Audit {
    state: Mutex<(u64, VecDeque<Event>)>,
    path: Option<std::path::PathBuf>,
}
impl Default for Audit {
    fn default() -> Self { Self { state: Default::default(), path: std::env::var_os("MUXIVRA_AUDIT_PATH").map(Into::into) } }
}
impl Audit {
    pub fn record(&self, event: &'static str, server: Option<&str>, outcome: &'static str) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.0 += 1;
        let id = state.0;
        if state.1.len() >= 1024 { state.1.pop_front(); }
        state.1.push_back(Event {
            id, timestamp_ms: SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64,
            event, server: server.map(str::to_owned), outcome,
        });
        if let Some(path) = &self.path {
            // Best-effort local sanitized log; rotate at 1 MiB, keep one previous file.
            let write = (|| -> std::io::Result<()> {
                use std::io::Write;
                if std::fs::metadata(path).is_ok_and(|m| m.len() >= 1024 * 1024) {
                    let previous = path.with_extension("previous.jsonl");
                    std::fs::rename(path, previous)?;
                }
                let mut opts = std::fs::OpenOptions::new();
                opts.create(true).append(true);
                #[cfg(unix)] { use std::os::unix::fs::OpenOptionsExt; opts.mode(0o600); }
                let mut file = opts.open(path)?;
                serde_json::to_writer(&mut file,state.1.back().expect("event recorded"))?;
                file.write_all(b"\n")
            })();
            if write.is_err() { tracing::warn!("audit file write failed"); }
        }
    }
    pub fn persistent(&self) -> bool { self.path.is_some() }
    pub fn recent(&self, after: u64, limit: usize) -> Vec<Event> {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).1.iter()
            .filter(|e| e.id > after).take(limit.clamp(1, 200)).cloned().collect()
    }
}

/// A generation owns cancellation of every temporary probe and session connection.
/// Changing a backend, stopping it, or restarting it cancels only that generation.
#[derive(Clone, Debug)]
pub struct Generation(pub CancellationToken);
impl Default for Generation {
    fn default() -> Self { Self(CancellationToken::new()) }
}

/// Session restrictions are an additional deny-by-default boundary, never an elevation.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionPolicy {
    pub tools: Vec<String>,
    #[serde(default)]
    pub resources: Vec<String>,
    #[serde(default)]
    pub prompts: Vec<String>,
}
#[derive(Clone, Debug, Serialize)]
pub struct SessionStatus {
    pub id: u64,
    pub policy: Option<SessionPolicy>,
    pub backends: std::collections::BTreeMap<String, &'static str>,
}
#[derive(Default)]
pub struct Sessions(
    Mutex<(u64, std::collections::BTreeMap<u64, SessionStatus>)>,
    Mutex<std::collections::BTreeMap<u64, rmcp::service::Peer<rmcp::RoleServer>>>,
);
impl Sessions {
    pub fn attach(&self, id: u64, peer: rmcp::service::Peer<rmcp::RoleServer>) {
        self.1.lock().unwrap_or_else(|e| e.into_inner()).insert(id,peer);
    }
    pub fn notify(&self, id: Option<u64>) {
        let peers: Vec<_> = self.1.lock().unwrap_or_else(|e| e.into_inner()).iter()
            .filter(|(n,_)| id.is_none_or(|id| **n == id)).map(|(_,p)| p.clone()).collect();
        // Store mutations are also callable in synchronous unit tests.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                use futures::{stream, StreamExt};
                stream::iter(peers).for_each_concurrent(8,|p| async move {
                    let _ = tokio::time::timeout(std::time::Duration::from_secs(2),p.notify_tool_list_changed()).await;
                }).await;
            });
        }
    }
}
impl Sessions {
    pub fn register(&self) -> u64 {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        s.0 += 1;
        let id = s.0;
        s.1.insert(id, SessionStatus { id, policy: None, backends: Default::default() });
        id
    }
    pub fn remove(&self, id: u64) { self.0.lock().unwrap_or_else(|e| e.into_inner()).1.remove(&id); self.1.lock().unwrap_or_else(|e| e.into_inner()).remove(&id); }
    pub fn get(&self, id: u64) -> Option<SessionStatus> { self.0.lock().unwrap_or_else(|e| e.into_inner()).1.get(&id).cloned() }
    pub fn all(&self) -> Vec<SessionStatus> { self.0.lock().unwrap_or_else(|e| e.into_inner()).1.values().cloned().collect() }
    pub fn set(&self, id: u64, policy: SessionPolicy) -> bool {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = s.1.get_mut(&id) { entry.policy = Some(policy); true } else { false }
    }
    pub fn revoke_backend(&self, name: &str) {
        for entry in self.0.lock().unwrap_or_else(|e| e.into_inner()).1.values_mut() {
            if entry.backends.contains_key(name) { entry.backends.insert(name.into(), "revoked"); }
        }
    }
    pub fn backend(&self, id: u64, name: &str, status: &'static str) {
        if let Some(entry) = self.0.lock().unwrap_or_else(|e| e.into_inner()).1.get_mut(&id) { entry.backends.insert(name.into(), status); }
    }
}
