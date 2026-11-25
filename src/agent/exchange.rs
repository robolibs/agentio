use peerbus::{
    AckServer, AnsServer, Node, Peer, PipClient, PipServer, Publisher, PutClient, QueClient,
    ReqClient, ReqServer, Subscriber, wire_type_hash,
};
use std::sync::{Arc, mpsc};

use crate::directory::{ExchangeKind, ResolveRequest, TopicEntry};
use crate::error::{Error, Result};
use crate::naming::{RESERVED_PREFIX, is_reserved, normalize_topic, qualify_participant_topic};

use super::control::ControlCommand;
use super::core::{Agent, HostedRecord};
use super::registered::Registered;

/// A datapod message type peerbus can carry: shorthand for
/// `DataPod + 'static` with a little-endian wire header.
pub trait Pod: datapod::DataPod<Header: datapod::LeWireHeader> + 'static {}

impl<T> Pod for T
where
    T: datapod::DataPod + 'static,
    T::Header: datapod::LeWireHeader,
{
}

/// The exchange family and wire types one topic is hosted with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Wire {
    pub(crate) exchange: ExchangeKind,
    pub(crate) request: u64,
    pub(crate) response: Option<u64>,
}

impl Wire {
    pub(crate) fn stream<T: Pod>() -> Self {
        Self {
            exchange: ExchangeKind::PubSub,
            request: wire_type_hash::<T>(),
            response: None,
        }
    }

    pub(crate) fn pair<A: Pod, B: Pod>(exchange: ExchangeKind) -> Self {
        Self {
            exchange,
            request: wire_type_hash::<A>(),
            response: Some(wire_type_hash::<B>()),
        }
    }

    pub(crate) fn record(self, topic: String) -> HostedRecord {
        HostedRecord {
            topic,
            exchange: self.exchange,
            request_type_hash: self.request,
            response_type_hash: self.response,
            qos: None,
            meta: Vec::new(),
        }
    }
}

/// Drain the topic ring's history at bind: traffic addressed to whoever
/// served the topic before this agent started.
fn drop_predecessor_traffic(topic: &str, mut take_one: impl FnMut() -> Result<bool>) -> Result<()> {
    let mut dropped = 0usize;
    while take_one()? {
        dropped += 1;
    }
    if dropped > 0 {
        tracing::debug!(topic, dropped, "dropped traffic that predates this server");
    }
    Ok(())
}

impl Agent {
    /// Open a hosted handle with `open`, then sign, register and announce its record.
    pub(crate) fn host<H>(
        &self,
        topic: &str,
        wire: Wire,
        open: impl FnOnce(&Node, &str) -> Result<H>,
    ) -> Result<Registered<H>> {
        let topic = normalize_topic(topic)?;
        if is_reserved(&topic) {
            return Err(Error::InvalidTopic {
                topic,
                reason: format!("topics under {RESERVED_PREFIX} are reserved for agentio"),
            });
        }
        let shared = self.shared();
        let _hosting = shared.hosting.lock().unwrap();
        let handle = open(&shared.node, &topic)?;
        let record = wire.record(topic);
        let entry = shared.sign(&record)?;
        self.register_hosted(record, &entry)?;
        Ok(Registered::new(handle, entry, Arc::downgrade(&self.inner)))
    }

    /// Resolve the owner of `topic` for `wire`, then open a client handle with `open`.
    pub(crate) fn connect<H>(
        &self,
        topic: &str,
        wire: Wire,
        open: impl FnOnce(&Node, Peer, &str) -> peerbus::Result<H>,
    ) -> Result<H> {
        let topic = normalize_topic(topic)?;
        let entry = self.resolve_exchange(&topic, wire)?;
        let peer = self.shared().dial(entry.endpoint_id());
        open(&self.shared().node, peer, &topic).map_err(Into::into)
    }

    pub(crate) fn resolve_exchange(&self, topic: &str, wire: Wire) -> Result<TopicEntry> {
        let shared = self.shared();
        let mut local_mismatch = None;
        if let Some(entry) = shared.directory.lookup_exchange(topic, wire.exchange) {
            match entry.validate_exchange(wire.exchange, wire.request, wire.response) {
                Ok(()) => return Ok(entry),
                Err(error) => local_mismatch = Some(error),
            }
        }
        let targets = shared.targets();
        if targets.is_empty() {
            return Err(local_mismatch.unwrap_or_else(|| {
                Error::ResolutionFailed(format!(
                    "topic '{topic}' has no configured resolution target"
                ))
            }));
        }
        let request = ResolveRequest::Query {
            topic: topic.to_string(),
            exchange: wire.exchange,
            request_type_hash: wire.request,
            response_type_hash: wire.response,
        };
        let (reply_tx, reply_rx) = mpsc::channel();
        self.inner
            .control_tx
            .try_send(ControlCommand::Query {
                target_ids: targets,
                request,
                reply: reply_tx,
            })
            .map_err(|error| Error::ControlPlane(error.to_string()))?;
        reply_rx
            .recv_timeout(shared.control_timeout)
            .map_err(|_| Error::ControlTimeout(shared.control_timeout))?
    }

    /// Publish a topic by name. Registers the topic in the local directory and announces it to peer machines.
    pub fn publish<T: Pod>(&self, topic: &str) -> Result<Registered<Publisher<T>>> {
        self.host(topic, Wire::stream::<T>(), |node, topic| {
            Ok(node.publisher::<T>(topic)?)
        })
    }

    /// Subscribe to a topic by name, resolving its owner Machine ID within the Agent composition.
    pub fn subscribe<T: Pod>(&self, topic: &str) -> Result<Subscriber<T>> {
        self.connect(topic, Wire::stream::<T>(), |node, peer, topic| {
            node.subscriber::<T>(peer, topic)
        })
    }

    /// Register a hosted publisher for a topic scoped to a participant name
    /// (`publish_in("perception", "scan")` hosts `/perception/scan`); an
    /// absolute topic is left as it is.
    pub fn publish_in<T: Pod>(
        &self,
        participant: &str,
        topic: &str,
    ) -> Result<Registered<Publisher<T>>> {
        self.publish::<T>(&qualify_participant_topic(participant, topic)?)
    }

    /// Register a hosted publisher for a topic under this agent's own
    /// participant prefix (see [`super::AgentBuilder::participant`]).
    pub fn publish_own<T: Pod>(&self, topic: &str) -> Result<Registered<Publisher<T>>> {
        self.publish::<T>(&self.own_topic(topic)?)
    }

    /// Subscribe to a topic under this agent's own participant prefix.
    pub fn subscribe_own<T: Pod>(&self, topic: &str) -> Result<Subscriber<T>> {
        self.subscribe::<T>(&self.own_topic(topic)?)
    }

    /// Subscribe to a topic scoped to a specific participant name (e.g. `subscribe_in("perception", "scan")` -> `/perception/scan`).
    pub fn subscribe_in<T: Pod>(&self, participant: &str, topic: &str) -> Result<Subscriber<T>> {
        self.subscribe::<T>(&qualify_participant_topic(participant, topic)?)
    }

    /// Register and serve a req/res service topic.
    pub fn req_server<Req: Pod, Res: Pod>(
        &self,
        topic: &str,
    ) -> Result<Registered<ReqServer<Req, Res>>> {
        self.host(
            topic,
            Wire::pair::<Req, Res>(ExchangeKind::ReqRes),
            |node, topic| {
                let mut server = node.req_server::<Req, Res>(topic)?;
                drop_predecessor_traffic(topic, || Ok(server.take()?.is_some()))?;
                Ok(server)
            },
        )
    }

    /// Create a req/res client targeting a service topic, resolving its owner Machine ID via referral.
    pub fn req_client<Req: Pod, Res: Pod>(&self, topic: &str) -> Result<ReqClient<Req, Res>> {
        self.connect(
            topic,
            Wire::pair::<Req, Res>(ExchangeKind::ReqRes),
            |node, peer, topic| node.req_client::<Req, Res>(peer, topic),
        )
    }

    /// Register and serve a que/ans service topic.
    pub fn que_server<Que: Pod, Ans: Pod>(
        &self,
        topic: &str,
    ) -> Result<Registered<AnsServer<Que, Ans>>> {
        self.host(
            topic,
            Wire::pair::<Que, Ans>(ExchangeKind::QueAns),
            |node, topic| {
                let mut server = node.que_server::<Que, Ans>(topic)?;
                drop_predecessor_traffic(topic, || Ok(server.take()?.is_some()))?;
                Ok(server)
            },
        )
    }

    /// Create a que/ans client targeting a service topic, resolving its owner Machine ID via referral.
    pub fn que_client<Que: Pod, Ans: Pod>(&self, topic: &str) -> Result<QueClient<Que, Ans>> {
        self.connect(
            topic,
            Wire::pair::<Que, Ans>(ExchangeKind::QueAns),
            |node, peer, topic| node.que_client::<Que, Ans>(peer, topic),
        )
    }

    /// Register and serve a put/ack service topic.
    pub fn put_server<Put: Pod, Ack: Pod>(
        &self,
        topic: &str,
    ) -> Result<Registered<AckServer<Put, Ack>>> {
        self.host(
            topic,
            Wire::pair::<Put, Ack>(ExchangeKind::PutAck),
            |node, topic| {
                let mut server = node.put_server::<Put, Ack>(topic)?;
                drop_predecessor_traffic(topic, || Ok(server.take()?.is_some()))?;
                Ok(server)
            },
        )
    }

    /// Create a put/ack client targeting a service topic, resolving its owner Machine ID via referral.
    pub fn put_client<Put: Pod, Ack: Pod>(&self, topic: &str) -> Result<PutClient<Put, Ack>> {
        self.connect(
            topic,
            Wire::pair::<Put, Ack>(ExchangeKind::PutAck),
            |node, peer, topic| node.put_client::<Put, Ack>(peer, topic),
        )
    }

    /// Register and serve a streaming pip service topic.
    pub fn pip_server<ClientMsg: Pod, ServerMsg: Pod>(
        &self,
        topic: &str,
    ) -> Result<Registered<PipServer<ClientMsg, ServerMsg>>> {
        self.host(
            topic,
            Wire::pair::<ClientMsg, ServerMsg>(ExchangeKind::Pip),
            |node, topic| Ok(node.pip_server::<ClientMsg, ServerMsg>(topic)?),
        )
    }

    /// Create a streaming pip client targeting a service topic, resolving its owner Machine ID via referral.
    pub fn pip_client<ClientMsg: Pod, ServerMsg: Pod>(
        &self,
        topic: &str,
    ) -> Result<PipClient<ClientMsg, ServerMsg>> {
        self.connect(
            topic,
            Wire::pair::<ClientMsg, ServerMsg>(ExchangeKind::Pip),
            |node, peer, topic| node.pip_client::<ClientMsg, ServerMsg>(peer, topic),
        )
    }
}
