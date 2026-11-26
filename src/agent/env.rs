use std::path::PathBuf;
use std::time::Duration;

use crate::identity::IdentitySource;

use super::builder::AgentBuilder;
use super::mode::{DirectoryMode, TryIntoBootstrapPeer};

impl AgentBuilder {
    /// A builder configured from `{prefix}_*` environment variables (see [`AgentBuilder::env`]).
    pub fn from_env(prefix: &str) -> Self {
        Self::new().env(prefix)
    }

    /// Apply `{prefix}_*` environment variables over this builder. Unset
    /// or empty variables leave the builder as it is; a malformed one makes
    /// [`AgentBuilder::build`] fail naming the variable.
    ///
    /// | Variable | Value | Effect |
    /// | --- | --- | --- |
    /// | `NAME` | text | [`AgentBuilder::name`] |
    /// | `PARTICIPANT` | text | [`AgentBuilder::participant`] |
    /// | `IDENTITY` | `random`, `ephemeral`, `name:<name>`, `file:<path>` or a `did:key` | [`AgentBuilder::identity`] |
    /// | `BOOTSTRAP` | peer list | [`AgentBuilder::bootstrap`] |
    /// | `BOOTSTRAP_LOCAL` | name list | [`AgentBuilder::bootstrap_local`] |
    /// | `ALLOW` | peer list | [`AgentBuilder::allow_peers`] |
    /// | `ALLOW_LOCAL` | name list | [`AgentBuilder::allow_local`] |
    /// | `ALLOW_ANY` | flag | [`AgentBuilder::allow_any_peer`] |
    /// | `FRONT_DOOR` | peer | [`DirectoryMode::FrontDoor`] |
    /// | `RELAY` | flag | off: [`AgentBuilder::no_relay`] |
    /// | `SHM` | flag | off: [`AgentBuilder::skip_shm`] |
    /// | `RENDEZVOUS` | flag | off: [`AgentBuilder::no_rendezvous`] |
    /// | `PRESENCE` | flag | off: [`AgentBuilder::no_presence`] |
    /// | `LEASE_MS` | integer | [`AgentBuilder::lease_duration`] |
    /// | `CONTROL_TIMEOUT_MS` | integer | [`AgentBuilder::control_timeout`] |
    /// | `METADATA` | `key=value` list split on `,` or `;` | [`AgentBuilder::metadata`] |
    ///
    /// Peer and name lists split on commas, semicolons and whitespace; a
    /// peer is an endpoint ID or `did:key`. Flags read `1`/`true`/`yes`/`on`
    /// or `0`/`false`/`no`/`off`.
    pub fn env(self, prefix: &str) -> Self {
        self.env_with(prefix, |key| std::env::var(key).ok())
    }

    /// [`AgentBuilder::env`] reading each variable through `lookup`.
    pub fn env_with(mut self, prefix: &str, lookup: impl Fn(&str) -> Option<String>) -> Self {
        let prefix = prefix.trim_end_matches('_');
        let key = |name: &str| format!("{prefix}_{name}");
        let var = |name: &str| {
            lookup(&key(name))
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };

        if let Some(name) = var("NAME") {
            self = self.name(name);
        }
        if let Some(participant) = var("PARTICIPANT") {
            self = self.participant(participant);
        }
        if let Some(identity) = var("IDENTITY") {
            match parse_identity(&identity) {
                Some(source) => self.identity_source = source,
                None => self.reject(&key("IDENTITY"), &identity),
            }
        }
        if let Some(peers) = var("BOOTSTRAP") {
            self = self.bootstrap(peer_list(&peers));
        }
        if let Some(names) = var("BOOTSTRAP_LOCAL") {
            for name in peer_list(&names) {
                self = self.bootstrap_local(name);
            }
        }
        if let Some(peers) = var("ALLOW") {
            self = self.allow_peers(peer_list(&peers));
        }
        if let Some(names) = var("ALLOW_LOCAL") {
            for name in peer_list(&names) {
                self = self.allow_local(name);
            }
        }
        if let Some(peer) = var("FRONT_DOOR") {
            match peer.as_str().try_into_bootstrap_peer() {
                Ok(id) => self.directory_mode = DirectoryMode::FrontDoor(id),
                Err(_) => self.reject(&key("FRONT_DOOR"), &peer),
            }
        }
        if let Some(on) = self.flag(&key("ALLOW_ANY"), var("ALLOW_ANY")) {
            self.allow_any_peer = on;
        }
        if let Some(on) = self.flag(&key("RELAY"), var("RELAY")) {
            self.no_relay = !on;
        }
        if let Some(on) = self.flag(&key("SHM"), var("SHM")) {
            self.skip_shm = !on;
        }
        if let Some(on) = self.flag(&key("RENDEZVOUS"), var("RENDEZVOUS")) {
            self.rendezvous = on;
        }
        if let Some(on) = self.flag(&key("PRESENCE"), var("PRESENCE")) {
            self.presence = on;
        }
        if let Some(lease) = self.millis(&key("LEASE_MS"), var("LEASE_MS")) {
            self = self.lease_duration(lease);
        }
        if let Some(timeout) = self.millis(&key("CONTROL_TIMEOUT_MS"), var("CONTROL_TIMEOUT_MS")) {
            self = self.control_timeout(timeout);
        }
        if let Some(pairs) = var("METADATA") {
            for pair in pairs
                .split([',', ';'])
                .map(str::trim)
                .filter(|p| !p.is_empty())
            {
                match pair.split_once('=') {
                    Some((name, value)) if !name.trim().is_empty() => {
                        self = self.metadata(name.trim(), value.trim());
                    }
                    _ => self.reject(&key("METADATA"), pair),
                }
            }
        }
        self
    }

    fn reject(&mut self, key: &str, value: &str) {
        self.configuration_errors
            .push(format!("{key} has an unusable value '{value}'"));
    }

    fn flag(&mut self, key: &str, value: Option<String>) -> Option<bool> {
        let value = value?;
        match value.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Some(true),
            "0" | "false" | "no" | "off" => Some(false),
            _ => {
                self.reject(key, &value);
                None
            }
        }
    }

    fn millis(&mut self, key: &str, value: Option<String>) -> Option<Duration> {
        let value = value?;
        match value.parse::<u64>() {
            Ok(ms) => Some(Duration::from_millis(ms)),
            Err(_) => {
                self.reject(key, &value);
                None
            }
        }
    }
}

fn peer_list(list: &str) -> Vec<&str> {
    list.split(|c: char| c == ',' || c == ';' || c.is_whitespace())
        .filter(|item| !item.is_empty())
        .collect()
}

fn parse_identity(value: &str) -> Option<IdentitySource> {
    match value {
        "random" => Some(IdentitySource::Random),
        "ephemeral" => Some(IdentitySource::Ephemeral),
        _ if value.starts_with("did:key:") => Some(IdentitySource::DidKey(value.to_string())),
        _ => match value.split_once(':')? {
            ("name", name) if !name.is_empty() => Some(IdentitySource::Name(name.to_string())),
            ("file", path) if !path.is_empty() => Some(IdentitySource::File(PathBuf::from(path))),
            _ => None,
        },
    }
}
