use peerbus::{EndpointAddr, EndpointId, Node, Peer, SecretKey};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use crate::directory::{
    ControlPlaneHealth, Directory, DirectoryHealth, DirectoryWatch, ExchangeKind, PRESENCE_PREFIX,
    PeerInfo, RecordQos, TopicEntry, TopicRecordSpec, presence_topic, unix_time_ms,
};
use crate::error::{Error, Result};
use crate::escape::ById;
use crate::identity::did_key;
use crate::naming::{NameTable, is_reserved, normalize_topic, qualify_participant_topic};
use crate::rendezvous::{self, LocalAgent};

use super::builder::AgentBuilder;
use super::control::{
    ControlCommand, ControlWorker, adopt_node_topics, queue_control_command, resolution_targets,
    withdraw_all,
};
use super::exchange::{RECONCILE_PAUSE, RETRY_PAUSE};
use super::mode::{DirectoryMode, TryIntoBootstrapPeer};

pub(crate) type HostedKey = (String, ExchangeKind);

/// The signed fields of one record this agent hosts, re-signed on renewal.
#[derive(Debug, Clone)]
pub(crate) struct HostedRecord {
    pub(crate) topic: String,
    pub(crate) exchange: ExchangeKind,
    pub(crate) request_type_hash: u64,
    pub(crate) response_type_hash: Option<u64>,
    pub(crate) qos: Option<RecordQos>,
    pub(crate) meta: Vec<(String, String)>,
    /// Whether the node gates this topic to a peer list while it is hosted.
    pub(crate) restricted: bool,
}

impl HostedRecord {
    pub(crate) fn key(&self) -> HostedKey {
        (self.topic.clone(), self.exchange)
    }
}

/// State shared by the agent handle, its control loop, and its resolver.
pub(crate) struct Shared {
    pub(crate) node: Node,
    pub(crate) secret: SecretKey,
    pub(crate) endpoint_id: EndpointId,
    pub(crate) machine_name: String,
    /// Random per-start nonce carried by every record this agent signs.
    pub(crate) instance: u64,
    pub(crate) directory: Directory,
    pub(crate) name_table: NameTable,
    pub(crate) mode: DirectoryMode,
    pub(crate) seeds: Vec<EndpointId>,
    pub(crate) hosted: Mutex<HashMap<HostedKey, HostedRecord>>,
    /// Records hosted as standby, claimed once no live owner record remains.
    pub(crate) standby: Mutex<HashMap<HostedKey, HostedRecord>>,
    /// Held while a handle is created and registered, and by renewal and
    /// adoption while they scan.
    pub(crate) hosting: Mutex<()>,
    /// Keys the agent withdrew; adoption leaves them alone.
    pub(crate) withdrawn: Mutex<HashSet<HostedKey>>,
    pub(crate) next_revision: AtomicU64,
    pub(crate) health: ControlPlaneHealth,
    pub(crate) lease_duration: Duration,
    pub(crate) control_timeout: Duration,
    /// Dial addresses given explicitly, by seed or by caller.
    pub(crate) addresses: Mutex<HashMap<EndpointId, EndpointAddr>>,
    /// Key/value pairs this agent publishes about itself.
    pub(crate) metadata: Mutex<BTreeMap<String, String>>,
    /// This agent's host-local rendezvous record, rewritten when it changes.
    pub(crate) local_record: Mutex<Option<LocalAgent>>,
}

impl Shared {
    /// A dial target for `id` carrying every address known for it: explicit
    /// addresses, the newest signed record it hosts, and its rendezvous record.
    pub(crate) fn dial(&self, id: EndpointId) -> Peer {
        let mut addrs = BTreeSet::new();
        if let Some(known) = self.addresses.lock().unwrap().get(&id) {
            addrs.extend(known.addrs.iter().cloned());
        }
        if let Some(signed) = self
            .directory
            .entries_of(&id)
            .into_iter()
            .max_by_key(TopicEntry::revision)
            .and_then(|entry| entry.addr())
        {
            addrs.extend(signed.addrs);
        }
        if id != self.endpoint_id
            && let Some(local) = rendezvous::find_local_endpoint(&id)
            && let Ok(local) = local.endpoint_addr()
        {
            addrs.extend(local.addrs);
        }
        let addr = (!addrs.is_empty()).then(|| EndpointAddr::from_parts(id, addrs));
        Peer {
            endpoint_id: id,
            addr,
        }
    }

    /// Rewrite the rendezvous record when the node's address or the metadata changed.
    pub(crate) fn refresh_rendezvous(&self) {
        let mut slot = self.local_record.lock().unwrap();
        let Some(record) = slot.as_mut() else {
            return;
        };
        let Ok(addr) = rendezvous::encode_addr(&self.node.endpoint_addr()) else {
            return;
        };
        let metadata = self.metadata.lock().unwrap().clone();
        if record.addr == addr && record.metadata == metadata {
            return;
        }
        record.addr = addr;
        record.metadata = metadata;
        if let Err(error) = rendezvous::publish(record) {
            tracing::warn!(%error, "agentio rendezvous record not refreshed");
        }
    }
    pub(crate) fn revision(&self) -> u64 {
        self.next_revision.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn lease_deadline(&self) -> u64 {
        let lease: u64 = self
            .lease_duration
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX);
        unix_time_ms().saturating_add(lease)
    }

    /// Sign a fresh revision of `record` with a full lease.
    pub(crate) fn sign(&self, record: &HostedRecord) -> Result<TopicEntry> {
        let mut spec = TopicRecordSpec::new(
            &record.topic,
            record.exchange,
            record.request_type_hash,
            record.response_type_hash,
            self.revision(),
            Some(&self.machine_name),
        )
        .lease_expires_at_ms(self.lease_deadline())
        .instance(self.instance)
        .addr(&self.node.endpoint_addr())
        .meta(record.meta.clone());
        if let Some(qos) = record.qos {
            spec = spec.qos(qos);
        }
        TopicEntry::signed(spec, &self.secret)
    }

    pub(crate) fn sync_names(&self) {
        self.name_table
            .sync_from_entries(&self.directory.all_entries());
    }

    pub(crate) fn targets(&self) -> Vec<EndpointId> {
        resolution_targets(&self.mode, &self.seeds)
    }
}

pub(crate) struct AgentInner {
    pub(crate) shared: Arc<Shared>,
    pub(crate) participant: Option<String>,
    pub(crate) allowed_peers: Mutex<Vec<EndpointId>>,
    pub(crate) allow_any_peer: bool,
    pub(crate) no_relay: bool,
    pub(crate) skip_shm: bool,
    pub(crate) rendezvous: Option<std::path::PathBuf>,
    pub(crate) control_tx: mpsc::SyncSender<ControlCommand>,
    pub(crate) workers: Mutex<Vec<ControlWorker>>,
}

impl Drop for AgentInner {
    fn drop(&mut self) {
        withdraw_all(self);
        if self.rendezvous.is_some() {
            crate::rendezvous::withdraw(&self.shared.endpoint_id);
        }
        let workers = match self.workers.get_mut() {
            Ok(workers) => std::mem::take(workers),
            Err(poisoned) => std::mem::take(poisoned.into_inner()),
        };
        for worker in &workers {
            let _ = worker.shutdown_tx.send(());
        }
        // Close the node on its own thread, outside any async runtime.
        let node = self.shared.node.clone();
        let closed = std::thread::Builder::new()
            .name("agentio-close".to_string())
            .spawn(move || node.close())
            .map(|closer| closer.join());
        match closed {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => {
                tracing::warn!(%error, "agentio node close failed during shutdown")
            }
            Ok(Err(_)) => tracing::error!("agentio node close panicked during shutdown"),
            Err(error) => tracing::warn!(%error, "agentio node close thread not started"),
        }
        for worker in workers {
            if worker.join_handle.join().is_err() {
                tracing::error!("agentio control worker panicked during shutdown");
            }
        }
    }
}

/// Main `Agent` composition and IO handle on top of `peerbus`.
#[derive(Clone)]
pub struct Agent {
    pub(crate) inner: Arc<AgentInner>,
}

impl Agent {
    /// Create an Agent builder.
    pub fn builder() -> AgentBuilder {
        AgentBuilder::new()
    }

    pub(crate) fn shared(&self) -> &Shared {
        &self.inner.shared
    }

    /// Return the canonical `EndpointId` of this Machine.
    pub fn endpoint_id(&self) -> EndpointId {
        self.shared().endpoint_id
    }

    /// Return the `EndpointAddr` of this Machine (ID + direct socket IP addresses).
    pub fn endpoint_addr(&self) -> peerbus::EndpointAddr {
        self.shared().node.endpoint_addr()
    }

    /// Return the `did:key` string representation of this Machine.
    pub fn did_key(&self) -> Result<String> {
        did_key::endpoint_to_did_key(&self.shared().endpoint_id)
    }

    /// Return the full W3C DID Document JSON representation for this Machine using `authbox`.
    pub fn did_document_json(&self) -> Result<String> {
        did_key::endpoint_to_did_document_json(&self.shared().endpoint_id)
    }

    /// Return the human-readable machine name.
    pub fn name(&self) -> &str {
        &self.shared().machine_name
    }

    /// Access the underlying `peerbus::Node`.
    pub fn node(&self) -> &Node {
        &self.shared().node
    }

    /// Wait for iroh transport to discover local network addresses and endpoints.
    pub fn wait_for_direct_addresses(&self, timeout: Duration) -> Result<()> {
        let result = self.shared().node.wait_for_direct_addresses(timeout);
        self.shared().refresh_rendezvous();
        result.map_err(Into::into)
    }

    /// Remember a dial address for a peer, so connections to it skip discovery.
    pub fn add_peer_addr(&self, addr: peerbus::EndpointAddr) {
        self.shared()
            .addresses
            .lock()
            .unwrap()
            .insert(addr.id, addr);
    }

    /// Every address known for `peer`: explicit, signed in its records, or
    /// read from its host-local rendezvous record.
    pub fn peer_addr(&self, peer: &EndpointId) -> Option<peerbus::EndpointAddr> {
        self.shared().dial(*peer).addr
    }

    /// The key/value pairs this agent publishes about itself.
    pub fn metadata(&self) -> BTreeMap<String, String> {
        self.shared().metadata.lock().unwrap().clone()
    }

    /// Set one metadata pair and republish the rendezvous and presence records.
    pub fn set_metadata(&self, key: impl Into<String>, value: impl Into<String>) {
        self.shared()
            .metadata
            .lock()
            .unwrap()
            .insert(key.into(), value.into());
        self.shared().refresh_rendezvous();
        self.republish_presence();
    }

    /// Every live agent of the composition known to the local directory,
    /// this one included, from their signed presence records.
    pub fn peers(&self) -> Vec<PeerInfo> {
        self.shared()
            .directory
            .entries_under(PRESENCE_PREFIX)
            .unwrap_or_default()
            .iter()
            .filter_map(PeerInfo::from_entry)
            .collect()
    }

    /// Watch presence records: [`crate::DirectoryEvent::Added`] when an agent
    /// joins, `Updated` when it restarts or changes metadata, `Withdrawn` when
    /// it shuts down and `Expired` when it stops renewing. Current peers
    /// arrive first. [`PeerInfo::from_entry`] reads each event's record.
    pub fn watch_peers(&self) -> Result<DirectoryWatch> {
        self.shared().directory.watch(PRESENCE_PREFIX, true)
    }

    /// Live peers whose machine name is `name`, newest presence lease first.
    pub fn peers_named(&self, name: &str) -> Vec<PeerInfo> {
        let mut named: Vec<PeerInfo> = self
            .peers()
            .into_iter()
            .filter(|peer| peer.name.as_deref() == Some(name))
            .collect();
        named.sort_by_key(|peer| std::cmp::Reverse(peer.lease_expires_at_ms));
        named
    }

    /// The live peer named `name`. When several share the name, the one
    /// renewed last wins: a restarted agent replaces its crashed self.
    pub fn peer_named(&self, name: &str) -> Option<PeerInfo> {
        self.peers_named(name).into_iter().next()
    }

    /// Wait up to `timeout` for a peer named `name`, reconciling with the
    /// seeds meanwhile.
    pub fn wait_for_peer(&self, name: &str, timeout: Duration) -> Result<PeerInfo> {
        let deadline = Instant::now() + timeout;
        let watch = self.watch_peers()?;
        let mut next_reconcile = Instant::now();
        loop {
            if let Some(peer) = self.peer_named(name) {
                return Ok(peer);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::ResolutionFailed(format!(
                    "no live agent named '{name}' within {timeout:?}"
                )));
            }
            if now >= next_reconcile {
                self.request_reconcile();
                next_reconcile = now + RECONCILE_PAUSE;
            }
            let _ = watch.recv_timeout(deadline.saturating_duration_since(now).min(RETRY_PAUSE));
        }
    }

    /// A direct handle to the live peer named `name` (see [`Agent::by_id`]).
    pub fn by_name(&self, name: &str) -> Result<ById<'_>> {
        let peer = self.peer_named(name).ok_or_else(|| {
            Error::ResolutionFailed(format!("no live agent named '{name}' in the directory"))
        })?;
        self.by_id(peer.endpoint_id)
    }

    /// Ask the control loop to reconcile with the seeds, without waiting.
    pub(crate) fn request_reconcile(&self) {
        let (reply, _) = mpsc::channel();
        let _ = self
            .inner
            .control_tx
            .try_send(ControlCommand::Reconcile { reply });
    }

    /// Host this agent's presence record.
    pub(crate) fn host_presence(&self) -> Result<()> {
        let shared = self.shared();
        let _hosting = shared.hosting.lock().unwrap();
        let record = HostedRecord {
            topic: presence_topic(&shared.endpoint_id),
            exchange: ExchangeKind::Presence,
            request_type_hash: 0,
            response_type_hash: None,
            qos: None,
            meta: shared
                .metadata
                .lock()
                .unwrap()
                .clone()
                .into_iter()
                .collect(),
            restricted: false,
        };
        let entry = shared.sign(&record)?;
        self.register_hosted(record, &entry)
    }

    /// Re-sign the presence record with the current metadata and announce it.
    fn republish_presence(&self) {
        let shared = self.shared();
        let _hosting = shared.hosting.lock().unwrap();
        let key = (presence_topic(&shared.endpoint_id), ExchangeKind::Presence);
        let record = {
            let mut hosted = shared.hosted.lock().unwrap();
            let Some(record) = hosted.get_mut(&key) else {
                return;
            };
            record.meta = shared
                .metadata
                .lock()
                .unwrap()
                .clone()
                .into_iter()
                .collect();
            record.clone()
        };
        let Ok(entry) = shared.sign(&record) else {
            return;
        };
        if shared.directory.register(entry.clone()).is_ok() {
            queue_control_command(&self.inner, ControlCommand::Announce(vec![entry]));
        }
    }

    /// Access the local `Directory`.
    pub fn directory(&self) -> &Directory {
        &self.shared().directory
    }

    /// Access the `NameTable`.
    pub fn name_table(&self) -> &NameTable {
        &self.shared().name_table
    }

    /// Return the outbound directory seeds configured for this Agent.
    pub fn bootstrap_peers(&self) -> &[EndpointId] {
        &self.shared().seeds
    }

    /// Return the peers authorized to open inbound connections.
    pub fn allowed_peers(&self) -> Vec<EndpointId> {
        self.inner.allowed_peers.lock().unwrap().clone()
    }

    /// Permit one more peer to open inbound connections to this live agent.
    /// Takes effect for the peer's next connection; an agent built with
    /// `allow_any_peer` is unchanged.
    pub fn allow_peer(&self, peer: impl TryIntoBootstrapPeer) -> Result<()> {
        let peer = peer.try_into_bootstrap_peer()?;
        self.shared().node.allow_peer(peer);
        let mut allowed = self.inner.allowed_peers.lock().unwrap();
        if !allowed.contains(&peer) {
            allowed.push(peer);
        }
        Ok(())
    }

    /// Whether an inbound connection from `peer` would be accepted now.
    pub fn allows_peer(&self, peer: &EndpointId) -> bool {
        self.shared().node.allows_peer(peer)
    }

    /// Revoke a peer: refuse its new connections, close its live inbound
    /// ones, and drop it from [`Agent::allowed_peers`]. Overrides
    /// `allow_any_peer`; [`Agent::allow_peer`] lifts it again. Returns
    /// whether the peer was allowed before. Same-host shared memory is not
    /// authenticated, so a co-located peer is revoked only with `skip_shm`.
    pub fn revoke_peer(&self, peer: impl TryIntoBootstrapPeer) -> Result<bool> {
        let peer = peer.try_into_bootstrap_peer()?;
        self.inner
            .allowed_peers
            .lock()
            .unwrap()
            .retain(|allowed| *allowed != peer);
        Ok(self.shared().node.disallow_peer(peer))
    }

    /// Accept remote connections for `topic` only from `peers`, in every
    /// exchange family. Enforced on QUIC; same-host shared memory is not
    /// authenticated.
    pub fn restrict_topic(
        &self,
        topic: &str,
        peers: impl IntoIterator<Item = EndpointId>,
    ) -> Result<()> {
        self.shared()
            .node
            .restrict_topic(&normalize_topic(topic)?, peers);
        Ok(())
    }

    /// Lift a [`Agent::restrict_topic`] rule.
    pub fn unrestrict_topic(&self, topic: &str) -> Result<()> {
        self.shared()
            .node
            .unrestrict_topic(&normalize_topic(topic)?);
        Ok(())
    }

    /// Whether a remote `peer` may open `topic` under the current rules.
    pub fn topic_allows(&self, topic: &str, peer: &EndpointId) -> bool {
        normalize_topic(topic)
            .map(|topic| self.shared().node.topic_allows(&topic, peer))
            .unwrap_or(false)
    }

    /// Return the configured directory mode.
    pub fn directory_mode(&self) -> &DirectoryMode {
        &self.shared().mode
    }

    /// Return whether inbound connections from any peer are permitted.
    pub fn allows_any_peer(&self) -> bool {
        self.inner.allow_any_peer
    }

    /// Return whether relay fallback is disabled.
    pub fn relay_disabled(&self) -> bool {
        self.inner.no_relay
    }

    /// Return whether shared-memory transport is disabled.
    pub fn shared_memory_disabled(&self) -> bool {
        self.inner.skip_shm
    }

    /// Snapshot observable directory control-plane counters.
    pub fn directory_health(&self) -> DirectoryHealth {
        self.shared().health.snapshot()
    }

    /// Fetch bounded signed snapshots from configured directory targets.
    pub fn reconcile_now(&self) -> Result<usize> {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.inner
            .control_tx
            .try_send(ControlCommand::Reconcile { reply: reply_tx })
            .map_err(|error| Error::ControlPlane(error.to_string()))?;
        let timeout = self.shared().control_timeout;
        reply_rx
            .recv_timeout(timeout)
            .map_err(|_| Error::ControlTimeout(timeout))?
    }

    /// Renew every locally hosted signed record and return the renewed count.
    pub fn renew_now(&self) -> usize {
        let (reply_tx, reply_rx) = mpsc::channel();
        if self
            .inner
            .control_tx
            .try_send(ControlCommand::Renew { reply: reply_tx })
            .is_err()
        {
            return 0;
        }
        reply_rx
            .recv_timeout(self.shared().control_timeout)
            .unwrap_or_default()
    }

    /// Create an escape hatch handle to call peerbus directly on a specific peer ID without directory resolution.
    pub fn by_id(&self, peer: impl TryIntoBootstrapPeer) -> Result<ById<'_>> {
        let (peer_id, addr) = peer.try_into_seed()?;
        if let Some(addr) = addr {
            self.add_peer_addr(addr);
        }
        Ok(ById::with_peer(
            &self.shared().node,
            self.shared().dial(peer_id),
        ))
    }

    /// The host-local rendezvous record this agent wrote, if any.
    pub fn rendezvous_path(&self) -> Option<&std::path::Path> {
        self.inner.rendezvous.as_deref()
    }

    /// Sign directory records for the topics the peerbus node hosts through
    /// [`Agent::node`] that the directory does not know yet, and announce
    /// them. The maintenance tick does this on its own every lease third;
    /// call it to make raw node topics visible at once. Returns how many
    /// records were added. peerbus keeps a topic listed after its raw
    /// handle drops, so an adopted record lives until the agent does; a
    /// record the agent withdrew itself is never adopted again.
    pub fn adopt_hosted_topics(&self) -> Result<usize> {
        let adopted = adopt_node_topics(self.shared());
        if !adopted.is_empty() {
            queue_control_command(&self.inner, ControlCommand::Announce(adopted.clone()));
        }
        Ok(adopted.len())
    }

    /// The participant prefix this agent qualifies its own relative topics
    /// with, if the builder set one.
    pub fn participant(&self) -> Option<&str> {
        self.inner.participant.as_deref()
    }

    /// A relative topic under this agent's participant prefix; absolute
    /// topics pass through. Fails when no participant is configured.
    pub fn own_topic(&self, topic: &str) -> Result<String> {
        match self.inner.participant.as_deref() {
            Some(participant) => qualify_participant_topic(participant, topic),
            None if topic.trim_start().starts_with('/') => normalize_topic(topic),
            None => Err(Error::Configuration(format!(
                "relative topic '{topic}' needs a participant prefix; set AgentBuilder::participant"
            ))),
        }
    }

    /// Live records under `prefix` in the local directory. agentio's own
    /// reserved records are left out unless `prefix` is itself reserved.
    pub fn topics(&self, prefix: &str) -> Result<Vec<TopicEntry>> {
        let prefix = normalize_topic(prefix)?;
        let keep_reserved = is_reserved(&prefix);
        Ok(self
            .shared()
            .directory
            .entries_under(&prefix)?
            .into_iter()
            .filter(|entry| keep_reserved || !is_reserved(entry.topic()))
            .collect())
    }

    /// Watch directory changes under `prefix`; the live records under it
    /// arrive first as [`crate::DirectoryEvent::Added`]. Remote records reach the
    /// local directory through reconciliation, queries and announcements.
    pub fn watch(&self, prefix: &str) -> Result<DirectoryWatch> {
        self.shared().directory.watch_topics(prefix, true)
    }

    /// Resolve a topic to its `TopicEntry` by looking up the local directory or performing referral resolution.
    pub fn resolve_topic(&self, topic: &str) -> Result<TopicEntry> {
        let normalized = normalize_topic(topic)?;
        if let Some(entry) = self.shared().directory.lookup(&normalized) {
            return Ok(entry);
        }

        Err(Error::ResolutionFailed(format!(
            "topic '{normalized}' is not present in the local directory; use a typed client for referral resolution"
        )))
    }

    /// Record a freshly signed hosted entry locally and queue its announcement.
    pub(crate) fn register_hosted(&self, record: HostedRecord, entry: &TopicEntry) -> Result<()> {
        let shared = self.shared();
        shared.directory.register(entry.clone())?;
        shared.withdrawn.lock().unwrap().remove(&record.key());
        shared.hosted.lock().unwrap().insert(record.key(), record);
        shared.sync_names();
        queue_control_command(&self.inner, ControlCommand::Announce(vec![entry.clone()]));
        Ok(())
    }
}
