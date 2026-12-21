use serde::{Deserialize, Serialize};
use std::{collections::{BTreeMap, BTreeSet, VecDeque}, sync::Mutex, time::{SystemTime, UNIX_EPOCH}};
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
/// Security decisions refer to a configured backend and its original protocol name.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ToolGrant {
    pub backend: String,
    pub name: String,
    /// Require exact top-level JSON values in the validated caller arguments.
    #[serde(default)]
    pub required_arguments: BTreeMap<String, serde_json::Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PhaseBinding {
    pub task_id: String,
    pub phase: String,
    pub upstreams: BTreeSet<String>,
    #[serde(default)]
    pub tool_grants: Vec<ToolGrant>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PolicyError {
    NoSession,
    VersionRequired,
    VersionConflict,
    InvalidMode,
    TaskConflict,
}

#[derive(Clone, Debug, Serialize)]
pub struct SessionStatus {
    pub id: u64,
    pub policy: Option<SessionPolicy>,
    pub policy_version: u64,
    pub strict: bool,
    pub binding: Option<PhaseBinding>,
    pub backends: BTreeMap<String, &'static str>,
}

impl SessionStatus {
    pub fn allows_backend(&self, backend: &str) -> bool {
        !self.strict || self.binding.as_ref().is_some_and(|p| p.upstreams.contains(backend))
    }

    pub fn tool_backend_granted(&self, backend: &str) -> bool {
        self.strict && self.allows_backend(backend)
            && self.binding.as_ref().is_some_and(|p| p.tool_grants.iter().any(|g| g.backend == backend))
    }

    pub fn allows_tool(&self, backend: &str, original: &str, alias: &str) -> bool {
        if self.strict {
            return self.allows_backend(backend) && self.binding.as_ref().is_some_and(|p| {
                p.tool_grants.iter().any(|g| g.backend == backend && g.name == original)
            });
        }
        self.policy.as_ref().is_none_or(|p| p.tools.iter().any(|n| n == alias))
    }

    pub fn allows_tool_arguments(&self, backend: &str, original: &str, args: &serde_json::Map<String, serde_json::Value>) -> bool {
        !self.strict || (self.allows_backend(backend) && self.binding.as_ref().is_some_and(|p| {
            p.tool_grants.iter().any(|g| g.backend == backend && g.name == original
                && g.required_arguments.iter().all(|(key, value)| args.get(key) == Some(value)))
        }))
    }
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
    pub fn register_with_policy(&self, strict: bool) -> u64 {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        s.0 += 1;
        let id = s.0;
        s.1.insert(id, SessionStatus {
            id, policy: strict.then(SessionPolicy::default), policy_version: 0,
            strict, binding: None, backends: Default::default(),
        });
        id
    }
    pub fn remove(&self, id: u64) { self.0.lock().unwrap_or_else(|e| e.into_inner()).1.remove(&id); self.1.lock().unwrap_or_else(|e| e.into_inner()).remove(&id); }
    pub fn get(&self, id: u64) -> Option<SessionStatus> { self.0.lock().unwrap_or_else(|e| e.into_inner()).1.get(&id).cloned() }
    pub fn all(&self) -> Vec<SessionStatus> { self.0.lock().unwrap_or_else(|e| e.into_inner()).1.values().cloned().collect() }
    /// Serialize a single nonblocking dispatch poll with policy replacement.
    /// The callback must not await, block, or re-enter Sessions.
    pub fn if_current<T>(&self, id: u64, expected: u64, action: impl FnOnce() -> T) -> Option<T> {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let session = state.1.get(&id)?;
        (session.policy_version == expected).then(action)
    }
    /// Compatibility sessions do not fence results on phase transitions.
    pub fn may_deliver_result(&self, id: u64, phase: u64) -> bool {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.1.get(&id).is_some_and(|s| !s.strict || s.policy_version == phase)
    }
    pub fn replace_policy(&self, id: u64, expected: Option<u64>, policy: SessionPolicy, binding: Option<PhaseBinding>) -> Result<u64, PolicyError> {
        let mut s = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let entry = s.1.get_mut(&id).ok_or(PolicyError::NoSession)?;
        if entry.strict && expected.is_none() { return Err(PolicyError::VersionRequired); }
        if expected.is_some_and(|v| v != entry.policy_version) { return Err(PolicyError::VersionConflict); }
        if entry.strict != binding.is_some() || (entry.strict && !policy.tools.is_empty()) {
            return Err(PolicyError::InvalidMode);
        }
        if let Some(current) = &entry.binding {
            if binding.as_ref().is_none_or(|next| current.task_id != next.task_id) { return Err(PolicyError::TaskConflict); }
        }
        let next = entry.policy_version.checked_add(1).ok_or(PolicyError::VersionConflict)?;
        entry.policy = Some(policy);
        entry.binding = binding;
        entry.policy_version = next;
        Ok(next)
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

#[cfg(test)]
mod phase_tests {
    use super::*;
    use serde_json::{Map, json};

    fn binding(task: &str, phase: &str) -> PhaseBinding {
        PhaseBinding {
            task_id: task.into(), phase: phase.into(), upstreams: BTreeSet::from(["assigned".into()]),
            tool_grants: vec![ToolGrant {
                backend: "assigned".into(), name: "read_case".into(),
                required_arguments: BTreeMap::from([("case_id".into(), json!("CASE-01"))]),
            }],
        }
    }

    #[test]
    fn strict_sessions_deny_startup_and_require_current_version() {
        let sessions = Sessions::default();
        let id = sessions.register_with_policy(true);
        let started = sessions.get(id).unwrap();
        assert_eq!(started.policy_version, 0);
        assert!(!started.allows_tool("assigned", "read_case", "legacy-name"));
        let execute = binding("task-1", "execute");
        assert_eq!(sessions.replace_policy(id, None, SessionPolicy::default(), Some(execute.clone())), Err(PolicyError::VersionRequired));
        assert_eq!(sessions.replace_policy(id, Some(0), SessionPolicy::default(), None), Err(PolicyError::InvalidMode));
        assert_eq!(sessions.replace_policy(id, Some(0), SessionPolicy::default(), Some(execute.clone())), Ok(1));
        let active = sessions.get(id).unwrap();
        assert!(active.tool_backend_granted("assigned"));
        assert!(!active.allows_tool("other", "read_case", "legacy-name"));
        assert!(active.allows_tool("assigned", "read_case", "new-name"));
        assert!(!active.allows_tool("assigned", "edit_case", "new-name"));
        assert!(!active.allows_tool_arguments("assigned", "read_case", &Map::new()));
        assert!(active.allows_tool_arguments("assigned", "read_case", json!({"case_id":"CASE-01"}).as_object().unwrap()));
        assert_eq!(sessions.replace_policy(id, Some(0), SessionPolicy::default(), Some(execute)), Err(PolicyError::VersionConflict));
        assert_eq!(sessions.replace_policy(id, Some(1), SessionPolicy::default(), Some(binding("task-2", "review"))), Err(PolicyError::TaskConflict));
        let mut review = binding("task-1", "review");
        review.tool_grants.clear();
        assert_eq!(sessions.replace_policy(id, Some(1), SessionPolicy::default(), Some(review)), Ok(2));
        assert!(!sessions.get(id).unwrap().allows_tool("assigned", "read_case", "new-name"));
    }

    #[test]
    fn dispatch_admission_and_policy_transition_share_the_same_boundary() {
        let sessions = Sessions::default();
        let id = sessions.register_with_policy(true);
        assert_eq!(sessions.replace_policy(id, Some(0), SessionPolicy::default(), Some(binding("task", "execute"))), Ok(1));

        // A pending queue poll has not admitted the operation. The callback
        // runs under the same lock used by policy replacement, then yields.
        let first = sessions.if_current(id, 1, || {
            assert!(matches!(sessions.0.try_lock(), Err(std::sync::TryLockError::WouldBlock)));
            std::task::Poll::<()>::Pending
        });
        assert_eq!(first, Some(std::task::Poll::Pending));
        assert_eq!(sessions.replace_policy(id, Some(1), SessionPolicy::default(), Some(binding("task", "review"))), Ok(2));
        assert_eq!(sessions.if_current(id, 1, || panic!("an old request reached queue admission")), None::<()>);
        assert!(!sessions.may_deliver_result(id, 1));
        assert_eq!(sessions.if_current(id, 2, || "admitted"), Some("admitted"));
        assert!(sessions.may_deliver_result(id, 2));
    }

    #[test]
    fn compatibility_sessions_retain_explicit_legacy_restrictions() {
        let sessions = Sessions::default();
        let id = sessions.register_with_policy(false);
        let started = sessions.get(id).unwrap();
        assert!(started.allows_backend("other"));
        assert!(started.allows_tool("assigned", "read_case", "old-name"));
        let policy = SessionPolicy { tools: vec!["allowed".into()], ..SessionPolicy::default() };
        assert_eq!(sessions.replace_policy(id, None, policy, None), Ok(1));
        let updated = sessions.get(id).unwrap();
        assert!(updated.allows_tool("assigned", "read_case", "allowed"));
        assert!(!updated.allows_tool("assigned", "read_case", "denied"));
    }
}
