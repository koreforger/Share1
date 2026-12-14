use crate::{policy::RuntimePolicy, store::DuplicatePolicy};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    io::Read,
    net::SocketAddr,
    path::{Path, PathBuf},
};
fn ignore_environment_default() -> bool {
    true
}
/// Nonsecret per-instance configuration. Credentials belong in the protected
/// secret file; unknown fields (including plaintext credentials) are rejected.
#[derive(Default, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceConfig {
    pub format_version: u32,
    #[serde(default = "ignore_environment_default")]
    pub ignore_environment: bool,
    pub listen: Option<SocketAddr>,
    pub data_dir: Option<PathBuf>,
    pub snapshot_root: Option<PathBuf>,
    pub secrets_file: Option<PathBuf>,
    pub node_id: Option<String>,
    pub cluster_name: Option<String>,
    pub advertise_url: Option<String>,
    pub peers: Option<Vec<String>>,
    pub refresh_seconds: Option<u64>,
    pub retention_seconds: Option<u64>,
    pub min_free_bytes: Option<u64>,
    pub auth_file: Option<PathBuf>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub behind_tls_proxy: Option<bool>,
    pub runtime_policy: Option<RuntimePolicy>,
    pub refresh_policy: Option<BTreeMap<u32, u64>>,
    pub max_inflight: Option<usize>,
    pub request_timeout_seconds: Option<u64>,
    pub max_build_memory_bytes: Option<usize>,
    pub min_records: Option<BTreeMap<u32, u64>>,
    pub max_drop_fraction: Option<f64>,
    pub duplicate_policy: Option<BTreeMap<u32, DuplicatePolicy>>,
    // Deployment declarations; runtime reports that these permissions were not
    // qualified by an offline check. They never change process identity.
    pub service_account: Option<String>,
    pub snapshot_readers: Option<Vec<String>>,
}
impl ServiceConfig {
    pub fn load(path: Option<&Path>) -> Result<Self, String> {
        let Some(path) = path else {
            return Ok(Self::default());
        };
        #[cfg(windows)]
        if let Some(std::path::Component::Prefix(prefix)) = path.components().next()
            && !matches!(
                prefix.kind(),
                std::path::Prefix::Disk(_) | std::path::Prefix::VerbatimDisk(_)
            )
        {
            return Err("service profile must use local disk storage".into());
        }
        let mut bytes = Vec::new();
        std::fs::File::open(path)
            .map_err(|_| "service profile is unavailable")?
            .take(65537)
            .read_to_end(&mut bytes)
            .map_err(|_| "service profile could not be read")?;
        if bytes.len() > 65536 {
            return Err("service profile exceeds64KiB".into());
        }
        let payload = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
        let profile: Self = serde_json::from_slice(payload)
            .map_err(|_| "invalid service profile field, type or JSON syntax")?;
        if profile.format_version != 1 {
            return Err("unsupported service profile version".into());
        }
        Ok(profile)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn profiles_are_versioned_bounded_nonsecret_and_ignore_ambient_environment_by_default() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("profile.json");
        std::fs::write(&path, br#"{"format_version":1,"node_id":"cache-a"}"#).unwrap();
        let profile = ServiceConfig::load(Some(&path)).unwrap();
        assert!(profile.ignore_environment);
        assert_eq!(profile.node_id.as_deref(), Some("cache-a"));
        assert!(!ServiceConfig::load(None).unwrap().ignore_environment);
        for body in [
            br#"{"format_version":2}"#.as_slice(),
            br#"{"format_version":1,"sql_connection":"not-allowed"}"#,
            br#"{"node_id":"no-version"}"#,
        ] {
            std::fs::write(&path, body).unwrap();
            assert!(ServiceConfig::load(Some(&path)).is_err());
        }
        std::fs::write(&path, vec![b' '; 65537]).unwrap();
        assert!(ServiceConfig::load(Some(&path)).is_err());
    }
}
