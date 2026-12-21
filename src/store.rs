use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::{io::Write, path::{Path, PathBuf}, collections::BTreeMap, sync::{Arc, RwLock}, time::{SystemTime, UNIX_EPOCH}};
use crate::{config::{Config, ExposureConfig, ServerConfig}, health::Health, runtime::{Audit, Generation}};

#[derive(Clone)]
pub struct Snapshot {
    pub config: Arc<Config>,
    pub revision: String,
    pub health: Arc<Health>,
    pub generations: BTreeMap<String, Generation>,
}
pub struct ConfigStore {
    path: PathBuf,
    current: RwLock<Snapshot>,
    pub audit: Audit,
    pub sessions: crate::runtime::Sessions,
}
fn revision(data: &[u8]) -> String {
    Sha256::digest(data).iter().map(|b| format!("{b:02x}")).collect()
}
impl ConfigStore {
    pub fn load(path: &Path) -> Result<Self> {
        let path = path.canonicalize().context("config file must exist")?;
        let bytes = std::fs::read(&path)?;
        let config = Config::load(&path)?;
        ensure!(std::fs::read(&path)? == bytes, "config changed while reading; retry");
        let generations = config.servers.iter().map(|s| (s.name.clone(), Generation::default())).collect();
        let snapshot = Snapshot { generations, health: Arc::new(Health::new(&config)), config: Arc::new(config), revision: revision(&bytes) };
        Ok(Self { path, current: RwLock::new(snapshot), audit: Audit::default(), sessions: Default::default() })
    }
    pub fn snapshot(&self) -> Snapshot {
        self.current.read().unwrap_or_else(|e| e.into_inner()).clone()
    }
    /// Compare-and-swap update, persisted before publication. Transport changes revoke old generations; policy changes are live.
    pub fn change(&self, expected: &str, edit: impl FnOnce(&mut Config) -> Result<()>) -> Result<Snapshot, StoreError> {
        let mut state = self.current.write().unwrap_or_else(|e| e.into_inner());
        if state.revision != expected { return Err(StoreError::Conflict); }
        let disk = std::fs::read(&self.path).map_err(|_| StoreError::Io)?;
        if revision(&disk) != expected { return Err(StoreError::Conflict); }
        let mut config = (*state.config).clone();
        edit(&mut config).map_err(|e| StoreError::Invalid(e.to_string()))?;
        if let Err(e) = config.validate() { return Err(StoreError::Invalid(e.to_string())); }
        let bytes = serde_yaml::to_string(&config).map_err(|_| StoreError::Io)?.into_bytes();
        if bytes == disk { return Ok(state.clone()); }
        atomic_write(&self.path, &bytes).map_err(|_| StoreError::Io)?;
        let generations = config.servers.iter().map(|server| {
            let same = state.config.servers.iter().any(|s| s.same_connection(server));
            let generation = if same { state.generations.get(&server.name).cloned().unwrap_or_default() } else { Generation::default() };
            (server.name.clone(), generation)
        }).collect();
        for (name, old) in &state.generations {
            let unchanged = config.servers.iter().find(|s| &s.name == name).is_some_and(|s| state.config.servers.iter().any(|o| o.same_connection(s)));
            if !unchanged { old.0.cancel(); self.sessions.revoke_backend(name); }
        }
        self.audit.record("config_changed", None, "ok");
        let health = Arc::new(state.health.reconfigured(&state.config,&config,None));
        *state = Snapshot { generations, health, config: Arc::new(config), revision: revision(&bytes) };
        self.sessions.notify(None);
        Ok(state.clone())
    }
    pub fn set_enabled(&self, revision: &str, name: &str, enabled: bool) -> Result<Snapshot, StoreError> {
        self.change(revision, |cfg| {
            let server = cfg.servers.iter_mut().find(|s| s.name == name).ok_or_else(|| anyhow::anyhow!("server not found"))?;
            server.enabled = enabled;
            Ok(())
        })
    }
    pub fn restart(&self, expected: &str, name: &str) -> Result<Snapshot, StoreError> {
        let mut state = self.current.write().unwrap_or_else(|e| e.into_inner());
        let disk = std::fs::read(&self.path).map_err(|_| StoreError::Io)?;
        if state.revision != expected || revision(&disk) != expected { return Err(StoreError::Conflict); }
        if !state.config.servers.iter().any(|s| s.name == name && s.enabled) {
            return Err(StoreError::Invalid("enable the server before restarting".into()));
        }
        if let Some(old) = state.generations.insert(name.into(), Generation::default()) { old.0.cancel(); self.sessions.revoke_backend(name); }
        state.health = Arc::new(state.health.reconfigured(&state.config,&state.config,Some(name)));
        self.audit.record("restart", Some(name), "ok");
        self.sessions.notify(None);
        Ok(state.clone())
    }
    pub fn stop_all(&self) {
        for generation in self.snapshot().generations.values() { generation.0.cancel(); }
    }
    pub fn import_servers(&self, revision: &str, mut servers: Vec<ServerConfig>) -> Result<Snapshot, StoreError> {
        for server in &mut servers {
            if let crate::config::BackendTransport::Stdio { cwd: Some(cwd), .. } = &mut server.transport {
                if cwd.is_relative() { *cwd = self.path.parent().unwrap_or_else(|| Path::new(".")).join(&*cwd); }
            }
        }
        self.change(revision, |config| {
            for server in servers {
                ensure!(!server.enabled && !server.allow_all_tools && server.allowed_tools.is_empty()
                    && server.allowed_resources.is_empty() && server.allowed_prompts.is_empty(), "imported entries must be disabled and unpermitted");
                ensure!(!config.servers.iter().any(|s| s.name == server.name), "import name already registered");
                config.servers.push(server);
            }
            Ok(())
        })
    }
    pub fn put_server(&self, revision: &str, mut server: ServerConfig) -> Result<Snapshot, StoreError> {
        if let crate::config::BackendTransport::Stdio { cwd: Some(cwd), .. } = &mut server.transport {
            if cwd.is_relative() {
                *cwd = self.path.parent().unwrap_or_else(|| Path::new(".")).join(&*cwd);
            }
        }
        self.change(revision, |config| {
            if let Some(existing) = config.servers.iter_mut().find(|s| s.name == server.name) {
                *existing = server;
            } else { config.servers.push(server); }
            Ok(())
        })
    }
    pub fn delete_server(&self, revision: &str, name: &str) -> Result<Snapshot, StoreError> {
        self.change(revision, |config| {
            let count = config.servers.len();
            config.servers.retain(|s| s.name != name);
            ensure!(count != config.servers.len(), "server not found");
            // Remove pins associated with the removed backend.
            config.exposure.pinned_tools.retain(|name_or_alias| crate::catalog::alias_backend(name_or_alias) != Some(name));
            Ok(())
        })
    }
    pub fn put_exposure(&self, revision: &str, exposure: ExposureConfig) -> Result<Snapshot, StoreError> {
        self.change(revision, |config| { config.exposure = exposure; Ok(()) })
    }
}
#[derive(Debug)]
pub enum StoreError { Conflict, Invalid(String), Io }

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let temp = path.with_extension(format!("tmp-{}-{suffix}", std::process::id()));
    let result = (|| -> Result<()> {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temp, path)?;
        Ok(())
    })();
    if result.is_err() { let _ = std::fs::remove_file(&temp); }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn persisted_config_and_stale_revision() {
        let path = std::env::temp_dir().join(format!("muxivra-{}-{}.yaml",std::process::id(),SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()));
        std::fs::write(&path,"{}").unwrap();
        let store = ConfigStore::load(&path).unwrap();
        let before = store.snapshot();
        let server: ServerConfig = serde_json::from_value(serde_json::json!({"name":"local","connection":{"transport":"stdio","command":"sample"},"allowed_tools":["read"]})).unwrap();
        let after = store.put_server(&before.revision, server.clone()).unwrap();
        assert_ne!(before.revision,after.revision);
        assert!(before.config.servers.is_empty());
        assert_eq!(Config::load(&path).unwrap().servers.len(),1);
        assert!(matches!(store.put_server(&before.revision,server.clone()),Err(StoreError::Conflict)));
        let old = after.generations["local"].0.clone();
        let mut changed = server.clone();
        changed.allowed_tools.push("write".into());
        let policy = store.put_server(&after.revision,changed).unwrap();
        assert!(!old.is_cancelled());
        store.set_enabled(&policy.revision,"local",false).unwrap();
        assert!(old.is_cancelled());
        let _ = std::fs::remove_file(path);
    }
    #[test]
    fn deleting_backend_preserves_pins_for_similarly_named_backend() {
        let tmp = std::env::temp_dir().join(format!("muxivra-pins-{}-{}.yaml", std::process::id(), SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()));
        let a = crate::catalog::public_alias("local", "_inspect");
        let b = crate::catalog::public_alias("local_", "inspect");
        std::fs::write(&tmp, serde_json::to_vec(&serde_json::json!({
            "exposure": {"mode": "hybrid", "pinned_tools": [a, b]},
            "servers": [
                {"name":"local","connection":{"transport":"stdio","command":"fixture"}},
                {"name":"local_","connection":{"transport":"stdio","command":"fixture"}}
            ]
        })).unwrap()).unwrap();
        let store = ConfigStore::load(&tmp).unwrap();
        let next = store.delete_server(&store.snapshot().revision, "local").unwrap();
        assert_eq!(next.config.exposure.pinned_tools, vec![b]);
        std::fs::remove_file(tmp).unwrap();
    }

}
