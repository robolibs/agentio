use peerbus::{NodeSample, Subscriber};
use std::collections::BTreeMap;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use crate::directory::{DirectoryEvent, DirectoryWatch, ExchangeKind, TopicEntry};
use crate::error::Result;
use crate::naming::{is_reserved, normalize_topic};

use super::control::ControlCommand;
use super::core::Agent;
use super::exchange::{Pod, Wire};
use super::options::ClientOptions;

/// Pause between polls of the merged subscribers while waiting for a sample.
const POLL_SLICE: Duration = Duration::from_millis(1);

struct Member<T: Pod> {
    entry: TopicEntry,
    subscriber: Option<Subscriber<T>>,
}

/// Every publisher topic of type `T` under a prefix, merged into one
/// stream. Topics join as their records appear in the directory and leave
/// when they are withdrawn or expire; owner changes reopen the member.
pub struct PrefixSubscriber<T: Pod> {
    agent: Agent,
    prefix: String,
    wire: Wire,
    options: ClientOptions,
    watch: DirectoryWatch,
    members: BTreeMap<String, Member<T>>,
    cursor: usize,
    dropped: u64,
}

impl<T: Pod> PrefixSubscriber<T> {
    fn new(agent: &Agent, prefix: &str, options: ClientOptions) -> Result<Self> {
        let prefix = normalize_topic(prefix)?;
        let watch = agent.shared().directory.watch_topics(&prefix, true)?;
        let mut subscriber = Self {
            agent: agent.clone(),
            prefix,
            wire: Wire::stream::<T>(),
            options,
            watch,
            members: BTreeMap::new(),
            cursor: 0,
            dropped: 0,
        };
        subscriber.refresh_remote();
        subscriber.refresh();
        Ok(subscriber)
    }

    /// The watched prefix.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Topics currently merged, open or waiting to reopen.
    pub fn topics(&self) -> Vec<String> {
        self.members.keys().cloned().collect()
    }

    /// Samples members' owners overwrote before they were read.
    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    /// Ask the directory seeds for their records now instead of at the next maintenance tick.
    pub fn refresh_remote(&self) {
        let (reply, _) = mpsc::channel();
        let _ = self
            .agent
            .inner
            .control_tx
            .try_send(ControlCommand::Reconcile { reply });
    }

    /// The next queued sample of any member, with its topic, taking members in turn.
    pub fn take(&mut self) -> Result<Option<(String, NodeSample<T>)>> {
        self.refresh();
        let topics: Vec<String> = self.members.keys().cloned().collect();
        let count = topics.len();
        for step in 0..count {
            let index = (self.cursor + step) % count;
            let topic = &topics[index];
            let Some(member) = self.members.get_mut(topic) else {
                continue;
            };
            while let Some(subscriber) = member.subscriber.as_mut() {
                match subscriber.take() {
                    Ok(Some(sample)) => {
                        self.cursor = (index + 1) % count;
                        return Ok(Some((topic.clone(), sample)));
                    }
                    Ok(None) => break,
                    Err(peerbus::Error::Lagged { dropped }) => self.dropped += dropped,
                    Err(error) => {
                        tracing::debug!(%topic, %error, "prefix member dropped");
                        member.subscriber = None;
                    }
                }
            }
        }
        Ok(None)
    }

    /// Wait up to `timeout` for the next sample of any member.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<(String, NodeSample<T>)>> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(sample) = self.take()? {
                return Ok(Some(sample));
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            std::thread::sleep(POLL_SLICE);
        }
    }

    /// Apply directory events and reopen members whose subscriber is gone.
    fn refresh(&mut self) {
        while let Some(event) = self.watch.try_recv() {
            self.apply(event);
        }
        for (topic, member) in &mut self.members {
            if member.subscriber.is_none() {
                member.subscriber = open::<T>(&self.agent, &self.options, topic, &member.entry);
            }
        }
    }

    fn apply(&mut self, event: DirectoryEvent) {
        let entry = event.entry();
        if entry.exchange() != ExchangeKind::PubSub
            || entry.request_type_hash() != self.wire.request
            || is_reserved(entry.topic())
        {
            return;
        }
        let topic = entry.topic().to_string();
        if !event.is_live() {
            if self
                .members
                .get(&topic)
                .is_some_and(|member| member.entry.endpoint_id() == entry.endpoint_id())
            {
                self.members.remove(&topic);
            }
            return;
        }
        let unchanged = self.members.get(&topic).is_some_and(|member| {
            member.entry.endpoint_id() == entry.endpoint_id()
                && member.entry.instance() == entry.instance()
        });
        if !unchanged {
            self.members.insert(
                topic,
                Member {
                    entry: entry.clone(),
                    subscriber: None,
                },
            );
        }
    }
}

fn open<T: Pod>(
    agent: &Agent,
    options: &ClientOptions,
    topic: &str,
    entry: &TopicEntry,
) -> Option<Subscriber<T>> {
    let shared = agent.shared();
    let qos = options.effective_qos(entry.qos().map(Into::into));
    let peer = shared.dial(entry.endpoint_id());
    match shared.node.subscriber_with_qos::<T>(peer, topic, qos) {
        Ok(subscriber) => Some(subscriber),
        Err(error) => {
            tracing::debug!(%topic, %error, "prefix member did not open");
            None
        }
    }
}

impl Agent {
    /// Subscribe to every topic of type `T` under `prefix` as one stream (see [`PrefixSubscriber`]).
    pub fn subscribe_prefix<T: Pod>(
        &self,
        prefix: &str,
        options: ClientOptions,
    ) -> Result<PrefixSubscriber<T>> {
        PrefixSubscriber::new(self, prefix, options)
    }
}
