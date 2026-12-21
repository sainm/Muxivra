use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use std::{io::Write, path::{Path, PathBuf}, sync::{Arc, RwLock}, time::{SystemTime, UNIX_EPOCH}};
use crate::{config::{Config, ExposureConfig, ServerConfig}, health::Health};

#[derive(Clone)]
pub struct Snapshot {
    pub config: Arc<Config>,
    pub revision: String,
    pub health: Arc<Health>,
}
pub struct ConfigStore {
    path: PathBuf,
    current: RwLock<Snapshot>,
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
        let snapshot = Snapshot { health: Arc::new(Health::new(&config)), config: Arc::new(config), revision: revision(&bytes) };
        Ok(Self { path, current: RwLock::new(snapshot) })
    }
    pub fn snapshot(&self) -> Snapshot {
        self.current.read().unwrap_or_else(|e| e.into_inner()).clone()
    }
    /// Compare-and-swap update, persisted before publication. Old sessions retain old snapshots.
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
        *state = Snapshot { health: Arc::new(Health::new(&config)), config: Arc::new(config), revision: revision(&bytes) };
        Ok(state.clone())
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
            config.exposure.pinned_tools.retain(|name_or_alias| !name_or_alias.starts_with(&format!("{name}__")));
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
        assert!(matches!(store.put_server(&before.revision,server),Err(StoreError::Conflict)));
        let _ = std::fs::remove_file(path);
    }
}
