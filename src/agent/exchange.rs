use peerbus::{
    AckServer, AnsServer, Node, Peer, PipClient, PipServer, Publisher, PutClient, QueClient,
    ReqClient, ReqServer, Subscriber, TopicQos, wire_type_hash,
};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use crate::directory::{ExchangeKind, ResolveRequest, TopicEntry};
use crate::error::{Error, Result};
use crate::naming::{RESERVED_PREFIX, is_reserved, normalize_topic, qualify_participant_topic};

use super::control::{ControlCommand, internal_control_timeout};
use super::core::{Agent, HostedRecord};
use super::options::{ClientOptions, HostOptions};
use super::registered::Registered;

/// Longest pause between resolution attempts while waiting for an owner.
const RETRY_PAUSE: Duration = Duration::from_millis(200);
/// Shortest pause between reconciliation requests while waiting for a topic.
const RECONCILE_PAUSE: Duration = Duration::from_secs(1);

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

    pub(crate) fn record(self, topic: String, options: &HostOptions) -> HostedRecord {
        HostedRecord {
            topic,
            exchange: self.exchange,
            request_type_hash: self.request,
            response_type_hash: self.response,
            qos: options.qos.map(Into::into),
            meta: options.meta.clone(),
            restricted: options.allow_only.is_some(),
        }
    }
}

/// Whether a resolution failure may clear up while waiting.
pub(crate) fn retryable(error: &Error) -> bool {
    matches!(
        error,
        Error::ResolutionFailed(_)
            | Error::ControlTimeout(_)
            | Error::ControlPlane(_)
            | Error::TypeMismatch { .. }
            | Error::ExchangeMismatch { .. }
            | Error::OwnershipConflict { .. }
    )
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
        options: &HostOptions,
        open: impl FnOnce(&Node, &str, TopicQos) -> Result<H>,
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
        let handle = open(&shared.node, &topic, options.qos.unwrap_or_default())?;
        if let Some(peers) = &options.allow_only {
            shared.node.restrict_topic(&topic, peers.iter().copied());
        }
        let record = wire.record(topic, options);
        let registered = shared
            .sign(&record)
            .and_then(|entry| self.register_hosted(record.clone(), &entry).map(|()| entry));
        let entry = match registered {
            Ok(entry) => entry,
            Err(Error::OwnershipConflict { .. }) if options.standby => {
                let entry = shared.sign(&record)?;
                shared.standby.lock().unwrap().insert(record.key(), record);
                entry
            }
            Err(error) => {
                if record.restricted {
                    shared.node.unrestrict_topic(&record.topic);
                }
                return Err(error);
            }
        };
        Ok(Registered::new(handle, entry, Arc::downgrade(&self.inner)))
    }

    /// Resolve the owner of `topic` for `wire`, then open a client handle with `open`.
    pub(crate) fn connect<H>(
        &self,
        topic: &str,
        wire: Wire,
        options: &ClientOptions,
        open: impl FnOnce(&Node, Peer, &str, TopicQos) -> peerbus::Result<H>,
    ) -> Result<H> {
        let topic = normalize_topic(topic)?;
        let entry = self.resolve_waiting(&topic, wire, options.wait)?;
        let qos = options.effective_qos(entry.qos().map(Into::into));
        let peer = self.shared().dial(entry.endpoint_id());
        open(&self.shared().node, peer, &topic, qos).map_err(Into::into)
    }

    /// Ask the directory targets for an owner; the reply arrives on the returned channel by `deadline`.
    pub(crate) fn query_owner(
        &self,
        topic: &str,
        wire: Wire,
        deadline: Instant,
    ) -> Result<mpsc::Receiver<Result<TopicEntry>>> {
        let targets = self.shared().targets();
        if targets.is_empty() {
            return Err(Error::ResolutionFailed(format!(
                "topic '{topic}' has no configured resolution target"
            )));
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
                deadline,
                reply: reply_tx,
            })
            .map_err(|error| Error::ControlPlane(error.to_string()))?;
        Ok(reply_rx)
    }

    /// The local live record for `topic` that `wire` can use.
    pub(crate) fn local_owner(&self, topic: &str, wire: Wire) -> Result<Option<TopicEntry>> {
        match self
            .shared()
            .directory
            .lookup_exchange(topic, wire.exchange)
        {
            Some(entry) => entry
                .validate_exchange(wire.exchange, wire.request, wire.response)
                .map(|()| Some(entry)),
            None => Ok(None),
        }
    }

    /// One resolution attempt: the local directory, then the directory targets until `deadline`.
    fn resolve_until(&self, topic: &str, wire: Wire, deadline: Instant) -> Result<TopicEntry> {
        let local_mismatch = match self.local_owner(topic, wire) {
            Ok(Some(entry)) => return Ok(entry),
            Ok(None) => None,
            Err(error) => Some(error),
        };
        if self.shared().targets().is_empty()
            && let Some(error) = local_mismatch
        {
            return Err(error);
        }
        let budget = deadline.saturating_duration_since(Instant::now());
        let reply = self.query_owner(
            topic,
            wire,
            Instant::now() + internal_control_timeout(budget),
        )?;
        reply
            .recv_timeout(budget)
            .map_err(|_| Error::ControlTimeout(budget))?
    }

    pub(crate) fn resolve_exchange(&self, topic: &str, wire: Wire) -> Result<TopicEntry> {
        self.resolve_until(topic, wire, Instant::now() + self.shared().control_timeout)
    }

    /// Resolve, retrying recoverable failures until `wait` runs out; a
    /// directory change for the topic wakes the next attempt early.
    pub(crate) fn resolve_waiting(
        &self,
        topic: &str,
        wire: Wire,
        wait: Option<Duration>,
    ) -> Result<TopicEntry> {
        let Some(wait) = wait else {
            return self.resolve_exchange(topic, wire);
        };
        let deadline = Instant::now() + wait;
        let watch = self.shared().directory.watch(topic, false)?;
        loop {
            let attempt_end = deadline.min(Instant::now() + self.shared().control_timeout);
            let error = match self.resolve_until(topic, wire, attempt_end) {
                Ok(entry) => return Ok(entry),
                Err(error) => error,
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !retryable(&error) || remaining.is_zero() {
                return Err(error);
            }
            let _ = watch.recv_timeout(remaining.min(RETRY_PAUSE));
        }
    }

    /// Wait up to `timeout` for a live record of `topic`, of any exchange,
    /// in the local directory, asking the seeds to reconcile meanwhile.
    pub fn wait_for_topic(&self, topic: &str, timeout: Duration) -> Result<TopicEntry> {
        let topic = normalize_topic(topic)?;
        let deadline = Instant::now() + timeout;
        let directory = &self.shared().directory;
        let watch = directory.watch(&topic, false)?;
        let mut next_reconcile = Instant::now();
        loop {
            if let Some(entry) = directory.lookup(&topic) {
                return Ok(entry);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::ResolutionFailed(format!(
                    "topic '{topic}' did not appear within {timeout:?}"
                )));
            }
            if now >= next_reconcile {
                let (reply, _) = mpsc::channel();
                let _ = self
                    .inner
                    .control_tx
                    .try_send(ControlCommand::Reconcile { reply });
                next_reconcile = now + RECONCILE_PAUSE;
            }
            let _ = watch.recv_timeout(deadline.saturating_duration_since(now).min(RETRY_PAUSE));
        }
    }

    /// Publish a topic by name. Registers the topic in the local directory and announces it to peer machines.
    pub fn publish<T: Pod>(&self, topic: &str) -> Result<Registered<Publisher<T>>> {
        self.publish_with(topic, &HostOptions::default())
    }

    /// Publish a topic with explicit QoS and record metadata.
    pub fn publish_with<T: Pod>(
        &self,
        topic: &str,
        options: &HostOptions,
    ) -> Result<Registered<Publisher<T>>> {
        self.host(topic, Wire::stream::<T>(), options, |node, topic, qos| {
            Ok(node.publisher_with_qos::<T>(topic, qos)?)
        })
    }

    /// Subscribe to a topic by name, resolving its owner Machine ID within the Agent composition.
    pub fn subscribe<T: Pod>(&self, topic: &str) -> Result<Subscriber<T>> {
        self.subscribe_with(topic, &ClientOptions::default())
    }

    /// Subscribe with explicit QoS or a wait for the owner to appear.
    pub fn subscribe_with<T: Pod>(
        &self,
        topic: &str,
        options: &ClientOptions,
    ) -> Result<Subscriber<T>> {
        self.connect(
            topic,
            Wire::stream::<T>(),
            options,
            |node, peer, topic, qos| node.subscriber_with_qos::<T>(peer, topic, qos),
        )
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
        self.req_server_with(topic, &HostOptions::default())
    }

    /// Serve a req/res topic with explicit QoS and record metadata.
    pub fn req_server_with<Req: Pod, Res: Pod>(
        &self,
        topic: &str,
        options: &HostOptions,
    ) -> Result<Registered<ReqServer<Req, Res>>> {
        let wire = Wire::pair::<Req, Res>(ExchangeKind::ReqRes);
        self.host(topic, wire, options, |node, topic, qos| {
            let mut server = node.req_server_with_qos::<Req, Res>(topic, qos)?;
            drop_predecessor_traffic(topic, || Ok(server.take()?.is_some()))?;
            Ok(server)
        })
    }

    /// Create a req/res client targeting a service topic, resolving its owner Machine ID via referral.
    pub fn req_client<Req: Pod, Res: Pod>(&self, topic: &str) -> Result<ReqClient<Req, Res>> {
        self.req_client_with(topic, &ClientOptions::default())
    }

    /// Open a req/res client with explicit QoS or a wait for the owner.
    pub fn req_client_with<Req: Pod, Res: Pod>(
        &self,
        topic: &str,
        options: &ClientOptions,
    ) -> Result<ReqClient<Req, Res>> {
        let wire = Wire::pair::<Req, Res>(ExchangeKind::ReqRes);
        self.connect(topic, wire, options, |node, peer, topic, qos| {
            node.req_client_with_qos::<Req, Res>(peer, topic, qos)
        })
    }

    /// Register and serve a que/ans service topic.
    pub fn que_server<Que: Pod, Ans: Pod>(
        &self,
        topic: &str,
    ) -> Result<Registered<AnsServer<Que, Ans>>> {
        self.que_server_with(topic, &HostOptions::default())
    }

    /// Serve a que/ans topic with explicit QoS and record metadata.
    pub fn que_server_with<Que: Pod, Ans: Pod>(
        &self,
        topic: &str,
        options: &HostOptions,
    ) -> Result<Registered<AnsServer<Que, Ans>>> {
        let wire = Wire::pair::<Que, Ans>(ExchangeKind::QueAns);
        self.host(topic, wire, options, |node, topic, qos| {
            let mut server = node.ans_with_qos::<Que, Ans>(topic, qos)?;
            drop_predecessor_traffic(topic, || Ok(server.take()?.is_some()))?;
            Ok(server)
        })
    }

    /// Create a que/ans client targeting a service topic, resolving its owner Machine ID via referral.
    pub fn que_client<Que: Pod, Ans: Pod>(&self, topic: &str) -> Result<QueClient<Que, Ans>> {
        self.que_client_with(topic, &ClientOptions::default())
    }

    /// Open a que/ans client with explicit QoS or a wait for the owner.
    pub fn que_client_with<Que: Pod, Ans: Pod>(
        &self,
        topic: &str,
        options: &ClientOptions,
    ) -> Result<QueClient<Que, Ans>> {
        let wire = Wire::pair::<Que, Ans>(ExchangeKind::QueAns);
        self.connect(topic, wire, options, |node, peer, topic, qos| {
            node.que_client_with_qos::<Que, Ans>(peer, topic, qos)
        })
    }

    /// Register and serve a put/ack service topic.
    pub fn put_server<Put: Pod, Ack: Pod>(
        &self,
        topic: &str,
    ) -> Result<Registered<AckServer<Put, Ack>>> {
        self.put_server_with(topic, &HostOptions::default())
    }

    /// Serve a put/ack topic with explicit QoS and record metadata.
    pub fn put_server_with<Put: Pod, Ack: Pod>(
        &self,
        topic: &str,
        options: &HostOptions,
    ) -> Result<Registered<AckServer<Put, Ack>>> {
        let wire = Wire::pair::<Put, Ack>(ExchangeKind::PutAck);
        self.host(topic, wire, options, |node, topic, qos| {
            let mut server = node.ack_with_qos::<Put, Ack>(topic, qos)?;
            drop_predecessor_traffic(topic, || Ok(server.take()?.is_some()))?;
            Ok(server)
        })
    }

    /// Create a put/ack client targeting a service topic, resolving its owner Machine ID via referral.
    pub fn put_client<Put: Pod, Ack: Pod>(&self, topic: &str) -> Result<PutClient<Put, Ack>> {
        self.put_client_with(topic, &ClientOptions::default())
    }

    /// Open a put/ack client with explicit QoS or a wait for the owner.
    pub fn put_client_with<Put: Pod, Ack: Pod>(
        &self,
        topic: &str,
        options: &ClientOptions,
    ) -> Result<PutClient<Put, Ack>> {
        let wire = Wire::pair::<Put, Ack>(ExchangeKind::PutAck);
        self.connect(topic, wire, options, |node, peer, topic, qos| {
            node.put_client_with_qos::<Put, Ack>(peer, topic, qos)
        })
    }

    /// Register and serve a streaming pip service topic.
    pub fn pip_server<ClientMsg: Pod, ServerMsg: Pod>(
        &self,
        topic: &str,
    ) -> Result<Registered<PipServer<ClientMsg, ServerMsg>>> {
        self.pip_server_with(topic, &HostOptions::default())
    }

    /// Serve a pip topic with explicit QoS and record metadata.
    pub fn pip_server_with<ClientMsg: Pod, ServerMsg: Pod>(
        &self,
        topic: &str,
        options: &HostOptions,
    ) -> Result<Registered<PipServer<ClientMsg, ServerMsg>>> {
        let wire = Wire::pair::<ClientMsg, ServerMsg>(ExchangeKind::Pip);
        self.host(topic, wire, options, |node, topic, qos| {
            Ok(node.pip_server_with_qos::<ClientMsg, ServerMsg>(topic, qos)?)
        })
    }

    /// Create a streaming pip client targeting a service topic, resolving its owner Machine ID via referral.
    pub fn pip_client<ClientMsg: Pod, ServerMsg: Pod>(
        &self,
        topic: &str,
    ) -> Result<PipClient<ClientMsg, ServerMsg>> {
        self.pip_client_with(topic, &ClientOptions::default())
    }

    /// Open a pip client with explicit QoS or a wait for the owner.
    pub fn pip_client_with<ClientMsg: Pod, ServerMsg: Pod>(
        &self,
        topic: &str,
        options: &ClientOptions,
    ) -> Result<PipClient<ClientMsg, ServerMsg>> {
        let wire = Wire::pair::<ClientMsg, ServerMsg>(ExchangeKind::Pip);
        self.connect(topic, wire, options, |node, peer, topic, qos| {
            node.pip_client_with_qos::<ClientMsg, ServerMsg>(peer, topic, qos)
        })
    }
}
