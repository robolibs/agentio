use peerbus::EndpointId;
use std::collections::BTreeMap;

use super::entry::{ExchangeKind, TopicEntry};
use crate::error::Result;
use crate::identity::did_key;

/// Prefix under which every agent hosts its presence record.
pub const PRESENCE_PREFIX: &str = "/__agentio/agents";

/// The presence topic of one endpoint.
pub fn presence_topic(endpoint_id: &EndpointId) -> String {
    let hex: String = endpoint_id
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{PRESENCE_PREFIX}/{hex}")
}

/// One live agent of the composition, as its signed presence record describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerInfo {
    /// The agent's endpoint.
    pub endpoint_id: EndpointId,
    /// The agent's machine name.
    pub name: Option<String>,
    /// Per-start nonce; it changes when the agent restarts with the same key.
    pub instance: u64,
    /// Key/value pairs the agent publishes about itself.
    pub metadata: BTreeMap<String, String>,
    /// Unix milliseconds when the presence lease runs out without renewal.
    pub lease_expires_at_ms: u64,
}

impl PeerInfo {
    /// The peer described by a presence record; `None` for any other record.
    pub fn from_entry(entry: &TopicEntry) -> Option<Self> {
        if entry.exchange() != ExchangeKind::Presence
            || entry.topic() != presence_topic(&entry.endpoint_id())
        {
            return None;
        }
        Some(Self {
            endpoint_id: entry.endpoint_id(),
            name: entry.machine_name().map(str::to_string),
            instance: entry.instance(),
            metadata: entry.meta().iter().cloned().collect(),
            lease_expires_at_ms: entry.lease_expires_at_ms(),
        })
    }

    /// The peer's `did:key`.
    pub fn did_key(&self) -> Result<String> {
        did_key::endpoint_to_did_key(&self.endpoint_id)
    }
}
