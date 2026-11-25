use super::entry::{ExchangeKind, TopicEntry, TopicWithdrawal, unix_time_ms};
use crate::error::{Error, Result};
use crate::naming::{is_reserved, normalize_topic, topic_under};
use std::collections::HashMap;
use std::sync::{Arc, RwLock, mpsc};
use std::time::Duration;

type DirectoryKey = (String, ExchangeKind);

/// One change to the live directory, as a [`DirectoryWatch`] reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirectoryEvent {
    /// A record appeared for a topic and exchange that had none.
    Added(TopicEntry),
    /// The owner re-signed its record with different content: types, QoS,
    /// metadata or a new instance after a restart. Renewals are silent.
    Updated(TopicEntry),
    /// The owner withdrew the record, or it was removed locally.
    Withdrawn(TopicEntry),
    /// The record's lease ran out without renewal.
    Expired(TopicEntry),
}

impl DirectoryEvent {
    /// The record the event is about.
    pub fn entry(&self) -> &TopicEntry {
        match self {
            Self::Added(entry)
            | Self::Updated(entry)
            | Self::Withdrawn(entry)
            | Self::Expired(entry) => entry,
        }
    }

    /// Whether the record is live after this event.
    pub fn is_live(&self) -> bool {
        matches!(self, Self::Added(_) | Self::Updated(_))
    }
}

/// Receiver of directory events under one topic prefix. Dropping it
/// unregisters the watch at the next change.
#[derive(Debug)]
pub struct DirectoryWatch {
    rx: mpsc::Receiver<DirectoryEvent>,
}

impl DirectoryWatch {
    /// The next event, if one is queued.
    pub fn try_recv(&self) -> Option<DirectoryEvent> {
        self.rx.try_recv().ok()
    }

    /// Wait up to `timeout` for the next event.
    pub fn recv_timeout(&self, timeout: Duration) -> Option<DirectoryEvent> {
        self.rx.recv_timeout(timeout).ok()
    }

    /// Every queued event, oldest first.
    pub fn drain(&self) -> Vec<DirectoryEvent> {
        self.rx.try_iter().collect()
    }
}

#[derive(Debug)]
struct Watcher {
    prefix: String,
    skip_reserved: bool,
    tx: mpsc::Sender<DirectoryEvent>,
}

impl Watcher {
    fn covers(&self, topic: &str) -> bool {
        topic_under(topic, &self.prefix) && !(self.skip_reserved && is_reserved(topic))
    }
}

#[derive(Debug, Default)]
struct DirectoryState {
    entries: HashMap<DirectoryKey, TopicEntry>,
    generation: u64,
    watchers: Vec<Watcher>,
}

impl DirectoryState {
    /// Send events to every watcher whose prefix covers them, dropping closed watchers.
    fn notify(&mut self, events: Vec<DirectoryEvent>) {
        if events.is_empty() || self.watchers.is_empty() {
            return;
        }
        self.watchers.retain(|watcher| {
            events
                .iter()
                .filter(|event| watcher.covers(event.entry().topic()))
                .all(|event| watcher.tx.send(event.clone()).is_ok())
        });
    }
}

/// How one accepted entry changed the stored record.
enum Change {
    Unchanged,
    Renewed,
    Added,
    Updated,
}

impl Change {
    fn mutated(&self) -> bool {
        !matches!(self, Self::Unchanged)
    }

    fn event(&self, entry: &TopicEntry) -> Option<DirectoryEvent> {
        match self {
            Self::Added => Some(DirectoryEvent::Added(entry.clone())),
            Self::Updated => Some(DirectoryEvent::Updated(entry.clone())),
            Self::Unchanged | Self::Renewed => None,
        }
    }
}

#[derive(Debug, Clone, Default)]
/// Concurrent verified directory with leased, owner-scoped records.
pub struct Directory {
    state: Arc<RwLock<DirectoryState>>,
}

impl Directory {
    /// Create an empty directory.
    pub fn new() -> Self {
        Self::default()
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, DirectoryState> {
        self.state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Verify and register one entry, returning whether state changed.
    pub fn register(&self, entry: TopicEntry) -> Result<bool> {
        let now = unix_time_ms();
        entry.verify(now)?;
        let mut state = self.write();
        let mut events = prune_expired(&mut state, now);
        let change = apply_entry(&mut state.entries, entry.clone());
        let change = match change {
            Ok(change) => change,
            Err(error) => {
                state.notify(events);
                return Err(error);
            }
        };
        state.generation = state.generation.wrapping_add(u64::from(change.mutated()));
        events.extend(change.event(&entry));
        state.notify(events);
        Ok(change.mutated())
    }

    /// Verify and register multiple entries.
    pub fn register_many(&self, entries: impl IntoIterator<Item = TopicEntry>) -> Result<usize> {
        let entries: Vec<_> = entries.into_iter().collect();
        let now = unix_time_ms();
        for entry in &entries {
            entry.verify(now)?;
        }
        let mut state = self.write();
        let mut events = prune_expired(&mut state, now);
        let mut candidate = state.entries.clone();
        let mut count = 0;
        let mut changes = Vec::new();
        for entry in entries {
            match apply_entry(&mut candidate, entry.clone()) {
                Ok(change) => {
                    count += usize::from(change.mutated());
                    changes.extend(change.event(&entry));
                }
                Err(error) => {
                    state.notify(events);
                    return Err(error);
                }
            }
        }
        if count > 0 {
            state.entries = candidate;
            state.generation = state.generation.wrapping_add(1);
            events.extend(changes);
        }
        state.notify(events);
        Ok(count)
    }

    /// Look up one live record by normalized topic and exchange family.
    pub fn lookup_exchange(&self, topic: &str, exchange: ExchangeKind) -> Option<TopicEntry> {
        self.lookup_exchange_at(topic, exchange, unix_time_ms())
    }

    fn lookup_exchange_at(
        &self,
        topic: &str,
        exchange: ExchangeKind,
        now: u64,
    ) -> Option<TopicEntry> {
        let key = (topic.to_string(), exchange);
        let mut state = self.write();
        let events = prune_expired(&mut state, now);
        state.notify(events);
        state.entries.get(&key).cloned()
    }

    /// Look up any live exchange record for a normalized topic.
    pub fn lookup(&self, topic: &str) -> Option<TopicEntry> {
        let mut state = self.write();
        let events = prune_expired(&mut state, unix_time_ms());
        state.notify(events);
        state
            .entries
            .values()
            .find(|entry| entry.topic() == topic)
            .cloned()
    }

    /// Return all live entries in deterministic order.
    pub fn all_entries(&self) -> Vec<TopicEntry> {
        let mut state = self.write();
        let events = prune_expired(&mut state, unix_time_ms());
        state.notify(events);
        sorted_entries(&state.entries)
    }

    /// Live entries whose topic is `prefix` or lies under it, in deterministic order.
    pub fn entries_under(&self, prefix: &str) -> Result<Vec<TopicEntry>> {
        let prefix = normalize_topic(prefix)?;
        Ok(self
            .all_entries()
            .into_iter()
            .filter(|entry| topic_under(entry.topic(), &prefix))
            .collect())
    }

    /// Live records an owner hosts, in deterministic order.
    pub fn entries_of(&self, owner: &peerbus::EndpointId) -> Vec<TopicEntry> {
        self.all_entries()
            .into_iter()
            .filter(|entry| entry.endpoint_id() == *owner)
            .collect()
    }

    /// Watch changes under `prefix`. With `replay`, the current live
    /// records under it arrive first as [`DirectoryEvent::Added`].
    pub fn watch(&self, prefix: &str, replay: bool) -> Result<DirectoryWatch> {
        self.watch_with(prefix, replay, false)
    }

    /// Like [`Directory::watch`], leaving out reserved records unless the
    /// prefix itself is reserved.
    pub fn watch_topics(&self, prefix: &str, replay: bool) -> Result<DirectoryWatch> {
        let prefix = normalize_topic(prefix)?;
        let skip_reserved = !is_reserved(&prefix);
        self.watch_with(&prefix, replay, skip_reserved)
    }

    fn watch_with(
        &self,
        prefix: &str,
        replay: bool,
        skip_reserved: bool,
    ) -> Result<DirectoryWatch> {
        let (tx, rx) = mpsc::channel();
        let watcher = Watcher {
            prefix: normalize_topic(prefix)?,
            skip_reserved,
            tx,
        };
        let mut state = self.write();
        let events = prune_expired(&mut state, unix_time_ms());
        state.notify(events);
        if replay {
            for entry in sorted_entries(&state.entries) {
                if watcher.covers(entry.topic()) {
                    let _ = watcher.tx.send(DirectoryEvent::Added(entry));
                }
            }
        }
        state.watchers.push(watcher);
        Ok(DirectoryWatch { rx })
    }

    /// Drop records whose lease has run out, reporting them to watchers.
    pub fn prune(&self) {
        let mut state = self.write();
        let events = prune_expired(&mut state, unix_time_ms());
        state.notify(events);
    }

    #[cfg(test)]
    pub(crate) fn prune_expired_at(&self, now: u64) {
        let mut state = self.write();
        let events = prune_expired(&mut state, now);
        state.notify(events);
    }

    pub(crate) fn snapshot_page(
        &self,
        expected_generation: Option<u64>,
        offset: usize,
        limit: usize,
    ) -> Result<(u64, Vec<TopicEntry>, Option<usize>)> {
        let mut state = self.write();
        let events = prune_expired(&mut state, unix_time_ms());
        state.notify(events);
        if let Some(expected) = expected_generation
            && expected != state.generation
        {
            return Err(Error::SnapshotChanged {
                expected,
                actual: state.generation,
            });
        }
        let entries = sorted_entries(&state.entries);
        let end = offset.saturating_add(limit).min(entries.len());
        let page = entries.get(offset..end).unwrap_or(&[]).to_vec();
        Ok((state.generation, page, (end < entries.len()).then_some(end)))
    }

    /// Verify and apply a withdrawal bound to the exact current record.
    pub fn withdraw(&self, withdrawal: &TopicWithdrawal) -> Result<bool> {
        withdrawal.verify()?;
        let key = (withdrawal.topic().to_string(), withdrawal.exchange());
        let mut state = self.write();
        let events = prune_expired(&mut state, unix_time_ms());
        state.notify(events);
        let Some(current) = state.entries.get(&key) else {
            return Ok(false);
        };
        if current.endpoint_id() != withdrawal.endpoint_id() {
            return Err(Error::OwnershipConflict {
                topic: withdrawal.topic().to_string(),
            });
        }
        if !withdrawal.targets(current) || withdrawal.revision() <= current.revision() {
            return Err(Error::StaleRevision {
                topic: withdrawal.topic().to_string(),
            });
        }
        let removed = state.entries.remove(&key);
        state.generation = state.generation.wrapping_add(1);
        state.notify(removed.into_iter().map(DirectoryEvent::Withdrawn).collect());
        Ok(true)
    }

    /// Remove a local record without a signed remote withdrawal.
    pub fn remove(&self, topic: &str, exchange: ExchangeKind) -> Option<TopicEntry> {
        let mut state = self.write();
        let removed = state.entries.remove(&(topic.to_string(), exchange));
        if let Some(entry) = &removed {
            state.generation = state.generation.wrapping_add(1);
            state.notify(vec![DirectoryEvent::Withdrawn(entry.clone())]);
        }
        removed
    }
}

fn prune_expired(state: &mut DirectoryState, now: u64) -> Vec<DirectoryEvent> {
    let expired: Vec<DirectoryKey> = state
        .entries
        .iter()
        .filter(|(_, entry)| entry.lease_expires_at_ms() <= now)
        .map(|(key, _)| key.clone())
        .collect();
    if expired.is_empty() {
        return Vec::new();
    }
    state.generation = state.generation.wrapping_add(1);
    expired
        .into_iter()
        .filter_map(|key| state.entries.remove(&key))
        .map(DirectoryEvent::Expired)
        .collect()
}

fn apply_entry(
    entries: &mut HashMap<DirectoryKey, TopicEntry>,
    entry: TopicEntry,
) -> Result<Change> {
    let key = (entry.topic().to_string(), entry.exchange());
    let change = match entries.get(&key) {
        None => Change::Added,
        Some(current) => {
            if current.endpoint_id() != entry.endpoint_id() {
                return Err(Error::OwnershipConflict {
                    topic: entry.topic().to_string(),
                });
            }
            if entry.revision() < current.revision() {
                return Err(Error::StaleRevision {
                    topic: entry.topic().to_string(),
                });
            }
            if entry.revision() == current.revision() {
                if current == &entry {
                    return Ok(Change::Unchanged);
                }
                return Err(Error::RevisionConflict {
                    topic: entry.topic().to_string(),
                });
            }
            if current.same_content(&entry) {
                Change::Renewed
            } else {
                Change::Updated
            }
        }
    };
    entries.insert(key, entry);
    Ok(change)
}

fn sorted_entries(entries: &HashMap<DirectoryKey, TopicEntry>) -> Vec<TopicEntry> {
    let mut values: Vec<_> = entries.values().cloned().collect();
    values.sort_by(|left, right| {
        left.topic()
            .cmp(right.topic())
            .then_with(|| exchange_rank(left.exchange()).cmp(&exchange_rank(right.exchange())))
            .then_with(|| {
                left.endpoint_id()
                    .as_bytes()
                    .cmp(right.endpoint_id().as_bytes())
            })
            .then_with(|| left.revision().cmp(&right.revision()))
    });
    values
}

fn exchange_rank(exchange: ExchangeKind) -> u8 {
    match exchange {
        ExchangeKind::PubSub => 0,
        ExchangeKind::ReqRes => 1,
        ExchangeKind::QueAns => 2,
        ExchangeKind::PutAck => 3,
        ExchangeKind::Pip => 4,
        ExchangeKind::Presence => 5,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::{TopicRecordSpec, TopicWithdrawal};
    use peerbus::SecretKey;

    fn entry(secret: &SecretKey, revision: u64) -> TopicEntry {
        TopicEntry::signed(
            TopicRecordSpec::new(
                "/perception/pose",
                ExchangeKind::PubSub,
                12345,
                None,
                revision,
                Some("head"),
            ),
            secret,
        )
        .unwrap()
    }

    #[test]
    fn directory_accepts_valid_owner_updates_and_withdrawal() {
        let directory = Directory::new();
        let secret = SecretKey::generate();
        let first = entry(&secret, 1);
        let second = entry(&secret, 2);

        assert!(directory.register(first).unwrap());
        assert!(directory.register(second.clone()).unwrap());
        assert_eq!(directory.lookup("/perception/pose"), Some(second.clone()));

        let withdrawal = TopicWithdrawal::signed(&second, 3, &secret).unwrap();
        assert!(directory.withdraw(&withdrawal).unwrap());
        assert_eq!(directory.lookup("/perception/pose"), None);
    }

    #[test]
    fn competing_live_owner_is_rejected() {
        let directory = Directory::new();
        directory
            .register(entry(&SecretKey::generate(), 1))
            .unwrap();
        let conflict = directory.register(entry(&SecretKey::generate(), 1));
        assert!(matches!(conflict, Err(Error::OwnershipConflict { .. })));
    }

    #[test]
    fn tampered_signature_is_rejected() {
        let directory = Directory::new();
        let mut record = entry(&SecretKey::generate(), 1);
        record.signature_mut()[0] ^= 1;
        assert!(matches!(
            directory.register(record),
            Err(Error::InvalidSignature { .. })
        ));
    }

    #[test]
    fn older_revision_cannot_replace_newer_state() {
        let directory = Directory::new();
        let secret = SecretKey::generate();
        directory.register(entry(&secret, 2)).unwrap();
        assert!(matches!(
            directory.register(entry(&secret, 1)),
            Err(Error::StaleRevision { .. })
        ));
    }

    #[test]
    fn equal_revision_requires_the_identical_record() {
        let directory = Directory::new();
        let secret = SecretKey::generate();
        let first = entry(&secret, 1);
        let changed = TopicEntry::signed(
            TopicRecordSpec::new(
                "/perception/pose",
                ExchangeKind::PubSub,
                12345,
                None,
                1,
                Some("head"),
            )
            .lease_expires_at_ms(first.lease_expires_at_ms().saturating_add(1)),
            &secret,
        )
        .unwrap();
        assert!(directory.register(first.clone()).unwrap());
        assert!(!directory.register(first).unwrap());
        assert!(matches!(
            directory.register(changed),
            Err(Error::RevisionConflict { .. })
        ));
    }

    #[test]
    fn withdrawal_only_removes_the_exact_signed_record() {
        let directory = Directory::new();
        let secret = SecretKey::generate();
        let old = entry(&secret, 1);
        let withdrawal = TopicWithdrawal::signed(&old, 2, &secret).unwrap();
        directory.register(old).unwrap();
        directory.remove("/perception/pose", ExchangeKind::PubSub);
        let replacement = entry(&secret, 3);
        directory.register(replacement.clone()).unwrap();
        assert!(matches!(
            directory.withdraw(&withdrawal),
            Err(Error::StaleRevision { .. })
        ));
        assert_eq!(directory.lookup("/perception/pose"), Some(replacement));
    }

    #[test]
    fn rejected_batch_does_not_partially_mutate() {
        let directory = Directory::new();
        let first_owner = SecretKey::generate();
        let other_owner = SecretKey::generate();
        let current = entry(&first_owner, 1);
        directory.register(current).unwrap();
        let valid = TopicEntry::signed(
            TopicRecordSpec::new(
                "/batch/valid",
                ExchangeKind::PubSub,
                1,
                None,
                1,
                None::<String>,
            ),
            &first_owner,
        )
        .unwrap();
        let conflict = entry(&other_owner, 2);
        assert!(directory.register_many([valid, conflict]).is_err());
        assert!(directory.lookup("/batch/valid").is_none());
    }

    #[test]
    fn pagination_detects_generation_changes() {
        let directory = Directory::new();
        let secret = SecretKey::generate();
        for index in 0..3 {
            directory
                .register(
                    TopicEntry::signed(
                        TopicRecordSpec::new(
                            format!("/page/{index}"),
                            ExchangeKind::PubSub,
                            1,
                            None,
                            index + 1,
                            None::<String>,
                        ),
                        &secret,
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        let (generation, first, next) = directory.snapshot_page(None, 0, 2).unwrap();
        assert_eq!(first.len(), 2);
        directory
            .register(
                TopicEntry::signed(
                    TopicRecordSpec::new(
                        "/page/new",
                        ExchangeKind::PubSub,
                        1,
                        None,
                        4,
                        None::<String>,
                    ),
                    &secret,
                )
                .unwrap(),
            )
            .unwrap();
        assert!(matches!(
            directory.snapshot_page(Some(generation), next.unwrap(), 2),
            Err(Error::SnapshotChanged { .. })
        ));
    }

    #[test]
    fn expired_records_are_not_resolved() {
        let directory = Directory::new();
        let secret = SecretKey::generate();
        let deadline = crate::directory::unix_time_ms().saturating_add(100);
        let record = TopicEntry::signed(
            TopicRecordSpec::new(
                "/short-lived",
                ExchangeKind::PubSub,
                1,
                None,
                1,
                None::<String>,
            )
            .lease_expires_at_ms(deadline),
            &secret,
        )
        .unwrap();
        directory.register(record).unwrap();
        assert_eq!(
            directory.lookup_exchange_at("/short-lived", ExchangeKind::PubSub, deadline),
            None
        );
    }

    fn spec_at(topic: &str, revision: u64, instance: u64) -> TopicRecordSpec {
        TopicRecordSpec::new(topic, ExchangeKind::PubSub, 1, None, revision, Some("m"))
            .instance(instance)
    }

    #[test]
    fn watch_reports_changes_but_not_renewals() {
        let directory = Directory::new();
        let secret = SecretKey::generate();
        let watch = directory.watch("/watched", false).unwrap();
        let other = directory.watch("/elsewhere", false).unwrap();
        let first = TopicEntry::signed(spec_at("/watched/a", 1, 7), &secret).unwrap();
        let renewal = TopicEntry::signed(spec_at("/watched/a", 2, 7), &secret).unwrap();
        let restart = TopicEntry::signed(spec_at("/watched/a", 3, 8), &secret).unwrap();
        directory.register(first.clone()).unwrap();
        directory.register(renewal).unwrap();
        directory.register(restart.clone()).unwrap();
        let withdrawal = TopicWithdrawal::signed(&restart, 4, &secret).unwrap();
        directory.withdraw(&withdrawal).unwrap();
        assert_eq!(
            watch.drain(),
            vec![
                DirectoryEvent::Added(first),
                DirectoryEvent::Updated(restart.clone()),
                DirectoryEvent::Withdrawn(restart),
            ]
        );
        assert!(other.drain().is_empty());
    }

    #[test]
    fn watch_reports_expiry_and_replays_live_records() {
        let directory = Directory::new();
        let secret = SecretKey::generate();
        let deadline = unix_time_ms().saturating_add(1_000);
        let short = TopicEntry::signed(
            spec_at("/live/short", 1, 1).lease_expires_at_ms(deadline),
            &secret,
        )
        .unwrap();
        let long = TopicEntry::signed(spec_at("/live/long", 2, 1), &secret).unwrap();
        directory.register(short.clone()).unwrap();
        directory.register(long.clone()).unwrap();
        let watch = directory.watch("/live", true).unwrap();
        assert_eq!(
            watch.drain(),
            vec![
                DirectoryEvent::Added(long),
                DirectoryEvent::Added(short.clone())
            ]
        );
        directory.prune_expired_at(deadline);
        assert_eq!(watch.drain(), vec![DirectoryEvent::Expired(short)]);
    }

    #[test]
    fn dropped_watch_is_unregistered() {
        let directory = Directory::new();
        let secret = SecretKey::generate();
        drop(directory.watch("/", false).unwrap());
        directory
            .register(TopicEntry::signed(spec_at("/gone", 1, 1), &secret).unwrap())
            .unwrap();
        assert!(directory.state.read().unwrap().watchers.is_empty());
    }

    #[test]
    fn prefix_listing_respects_segments() {
        let directory = Directory::new();
        let secret = SecretKey::generate();
        for (index, topic) in ["/a", "/a/b", "/ab"].iter().enumerate() {
            let entry = TopicEntry::signed(spec_at(topic, index as u64 + 1, 1), &secret).unwrap();
            directory.register(entry).unwrap();
        }
        let topics: Vec<_> = directory
            .entries_under("/a")
            .unwrap()
            .iter()
            .map(|entry| entry.topic().to_string())
            .collect();
        assert_eq!(topics, ["/a", "/a/b"]);
        assert_eq!(directory.entries_under("/").unwrap().len(), 3);
        assert_eq!(directory.entries_of(&secret.public()).len(), 3);
    }
}
