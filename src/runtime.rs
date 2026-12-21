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
#[derive(Default)]
pub struct Audit(Mutex<(u64, VecDeque<Event>)>);
impl Audit {
    pub fn record(&self, event: &'static str, server: Option<&str>, outcome: &'static str) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.0 += 1;
        let id = state.0;
        if state.1.len() >= 1024 { state.1.pop_front(); }
        state.1.push_back(Event {
            id, timestamp_ms: SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64,
            event, server: server.map(str::to_owned), outcome,
        });
    }
    pub fn recent(&self, after: u64, limit: usize) -> Vec<Event> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).1.iter()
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
