//! Host-local rendezvous. Every live agent leaves one JSON record under
//! `$XDG_RUNTIME_DIR/agentio/agents/`, named by its endpoint id, and removes
//! it on drop; a process on the same host lists them to find an agent by
//! name without knowing its id. Records whose process is gone are pruned by
//! whoever lists next, so a crashed agent does not linger. The record also
//! carries the agent's dial address, refreshed as the node learns new
//! addresses, so same-host peers connect without iroh discovery.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use peerbus::{EndpointAddr, EndpointId};
use serde::{Deserialize, Serialize};

use crate::agent::TryIntoBootstrapPeer;
use crate::error::{Error, Result};
use crate::identity::did_key::{did_key_to_endpoint, endpoint_to_did_key};

/// One live agent on this host.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LocalAgent {
    /// The builder name, if the agent has one.
    pub name: Option<String>,
    /// The participant prefix, if the agent has one.
    pub participant: Option<String>,
    /// `did:key` of the endpoint.
    pub did: String,
    /// Postcard encoding of the endpoint address, lowercase hex.
    pub addr: String,
    /// The hosting process.
    pub pid: u32,
    /// Unix milliseconds when the agent was built.
    pub started_unix_ms: u64,
    /// Free-form key/value pairs the agent publishes about itself.
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

impl LocalAgent {
    /// A record for an agent hosted by this process, started now.
    pub fn new(
        name: Option<&str>,
        participant: Option<&str>,
        endpoint_id: &EndpointId,
        addr: &EndpointAddr,
        metadata: BTreeMap<String, String>,
    ) -> Result<Self> {
        Ok(Self {
            name: name.map(str::to_string),
            participant: participant.map(str::to_string),
            did: endpoint_to_did_key(endpoint_id)?,
            addr: encode_addr(addr)?,
            pid: std::process::id(),
            started_unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX),
            metadata,
        })
    }

    /// The endpoint id behind `did`.
    pub fn endpoint_id(&self) -> Result<EndpointId> {
        did_key_to_endpoint(&self.did)
    }

    /// The endpoint address behind `addr`.
    pub fn endpoint_addr(&self) -> Result<EndpointAddr> {
        let bytes = hex_to_bytes(&self.addr).ok_or_else(|| {
            Error::Format(format!("rendezvous address is not hex: {}", self.addr))
        })?;
        Ok(postcard::from_bytes(&bytes)?)
    }
}

impl TryIntoBootstrapPeer for &LocalAgent {
    fn try_into_bootstrap_peer(self) -> Result<EndpointId> {
        self.endpoint_id()
    }

    fn try_into_seed(self) -> Result<(EndpointId, Option<EndpointAddr>)> {
        Ok((self.endpoint_id()?, self.endpoint_addr().ok()))
    }
}

impl TryIntoBootstrapPeer for LocalAgent {
    fn try_into_bootstrap_peer(self) -> Result<EndpointId> {
        self.endpoint_id()
    }

    fn try_into_seed(self) -> Result<(EndpointId, Option<EndpointAddr>)> {
        (&self).try_into_seed()
    }
}

/// Where this host's records live: `AGENTIO_RENDEZVOUS_DIR`, else
/// `$XDG_RUNTIME_DIR/agentio/agents`, else a per-user directory under the
/// system temp dir.
pub fn rendezvous_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os("AGENTIO_RENDEZVOUS_DIR") {
        return PathBuf::from(dir);
    }
    if let Some(runtime) = std::env::var_os("XDG_RUNTIME_DIR") {
        return PathBuf::from(runtime).join("agentio").join("agents");
    }
    let user = std::env::var("USER").unwrap_or_else(|_| "user".to_string());
    std::env::temp_dir()
        .join(format!("agentio-{user}"))
        .join("agents")
}

/// Every live agent on this host, oldest first. Records of dead processes
/// are removed here and whenever an agent publishes its own, so a signalled
/// process never leaves a file behind for longer than the next agent start.
pub fn local_agents() -> Vec<LocalAgent> {
    let Ok(dir) = std::fs::read_dir(rendezvous_dir()) else {
        return Vec::new();
    };
    let mut agents = Vec::new();
    for item in dir.flatten() {
        let path = item.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        match read_record(&path) {
            Some(record) if pid_alive(record.pid) => agents.push(record),
            _ => {
                let _ = std::fs::remove_file(&path);
            }
        }
    }
    agents.sort_by_key(|a| a.started_unix_ms);
    agents
}

/// The live agent with this builder name, the oldest when several share it.
pub fn find_local(name: &str) -> Option<LocalAgent> {
    local_agents()
        .into_iter()
        .find(|agent| agent.name.as_deref() == Some(name))
}

/// The live agent with this `did:key`.
pub fn find_local_did(did: &str) -> Option<LocalAgent> {
    let endpoint_id = did_key_to_endpoint(did).ok()?;
    find_local_endpoint(&endpoint_id)
}

/// The live agent with this endpoint id, read from its own record file.
pub fn find_local_endpoint(endpoint_id: &EndpointId) -> Option<LocalAgent> {
    read_record(&record_path(endpoint_id)).filter(|record| pid_alive(record.pid))
}

fn read_record(path: &std::path::Path) -> Option<LocalAgent> {
    let text = std::fs::read_to_string(path).ok()?;
    serde_json::from_str::<LocalAgent>(&text).ok()
}

pub(crate) fn record_path(endpoint_id: &EndpointId) -> PathBuf {
    rendezvous_dir().join(format!("{}.json", bytes_to_hex(endpoint_id.as_bytes())))
}

/// Write or replace this agent's record.
pub(crate) fn publish(record: &LocalAgent) -> Result<PathBuf> {
    let path = record_path(&record.endpoint_id()?);
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let _ = local_agents();
    let json =
        serde_json::to_string_pretty(record).map_err(|error| Error::Format(error.to_string()))?;
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, json)?;
    std::fs::rename(&tmp, &path)?;
    Ok(path)
}

pub(crate) fn withdraw(endpoint_id: &EndpointId) {
    let _ = std::fs::remove_file(record_path(endpoint_id));
}

pub(crate) fn encode_addr(addr: &EndpointAddr) -> Result<String> {
    Ok(bytes_to_hex(&postcard::to_stdvec(addr)?))
}

#[cfg(unix)]
fn pid_alive(pid: u32) -> bool {
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    // SAFETY: signal 0 performs only the existence and permission check.
    let result = unsafe { libc::kill(pid, 0) };
    result == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[cfg(not(unix))]
fn pid_alive(_pid: u32) -> bool {
    true
}

fn bytes_to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn hex_to_bytes(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_round_trips() {
        let bytes = [0u8, 1, 0xab, 0xff];
        assert_eq!(bytes_to_hex(&bytes), "0001abff");
        assert_eq!(hex_to_bytes("0001abff").unwrap(), bytes);
        assert!(hex_to_bytes("abc").is_none());
        assert!(hex_to_bytes("zz").is_none());
    }

    #[test]
    fn own_process_is_alive_and_a_free_pid_is_not() {
        assert!(pid_alive(std::process::id()));
        assert!(!pid_alive(u32::MAX - 1));
    }

    #[test]
    fn records_without_metadata_still_parse() {
        let secret = peerbus::SecretKey::generate();
        let record = LocalAgent::new(
            Some("old"),
            None,
            &secret.public(),
            &EndpointAddr::new(secret.public()),
            BTreeMap::new(),
        )
        .unwrap();
        let mut json: serde_json::Value = serde_json::to_value(&record).unwrap();
        json.as_object_mut().unwrap().remove("metadata");
        let parsed: LocalAgent = serde_json::from_value(json).unwrap();
        assert_eq!(parsed, record);
        assert_eq!(parsed.endpoint_addr().unwrap().id, secret.public());
    }
}
