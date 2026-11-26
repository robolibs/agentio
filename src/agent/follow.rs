use peerbus::{
    NodeSample, Peer, PipClient, PutClient, QueClient, ReqClient, ResSample, Subscriber, TopicQos,
};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use crate::directory::{DirectoryEvent, DirectoryWatch, ExchangeKind, TopicEntry};
use crate::error::{Error, Result};
use crate::naming::normalize_topic;

use super::control::internal_control_timeout;
use super::core::Agent;
use super::exchange::{Pod, Wire};
use super::options::ClientOptions;

/// Longest single wait while a follow handle polls for an owner.
const POLL_SLICE: Duration = Duration::from_millis(50);
/// Shortest pause between remote queries for a missing owner.
const QUERY_PAUSE: Duration = Duration::from_millis(500);
/// Shortest pause between attempts to reopen after a failed open.
const OPEN_PAUSE: Duration = Duration::from_millis(100);

type Opener<H> = Box<dyn FnMut(&peerbus::Node, Peer, &str, TopicQos) -> peerbus::Result<H> + Send>;

/// A client handle that follows its topic's owner. It reopens against the
/// directory's current record whenever the owner changes, restarts with a
/// new instance, withdraws or expires, so a restarted host or a standby
/// taking over is picked up without the caller rebuilding anything.
pub struct Follow<H> {
    agent: Agent,
    topic: String,
    wire: Wire,
    options: ClientOptions,
    open: Opener<H>,
    watch: DirectoryWatch,
    handle: Option<H>,
    entry: Option<TopicEntry>,
    pending: Option<mpsc::Receiver<Result<TopicEntry>>>,
    next_query: Instant,
    next_open: Instant,
    opened: u64,
    dropped: u64,
    last_error: Option<Error>,
}

impl<H> Follow<H> {
    pub(crate) fn new(
        agent: &Agent,
        topic: &str,
        wire: Wire,
        options: ClientOptions,
        open: Opener<H>,
    ) -> Result<Self> {
        let topic = normalize_topic(topic)?;
        let watch = agent.shared().directory.watch(&topic, false)?;
        let mut follow = Self {
            agent: agent.clone(),
            topic,
            wire,
            options,
            open,
            watch,
            handle: None,
            entry: None,
            pending: None,
            next_query: Instant::now(),
            next_open: Instant::now(),
            opened: 0,
            dropped: 0,
            last_error: None,
        };
        if let Some(wait) = follow.options.wait {
            follow.wait_handle(wait)?;
        } else {
            follow.handle();
        }
        Ok(follow)
    }

    /// The followed topic.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// The record the current handle was opened against.
    pub fn entry(&self) -> Option<&TopicEntry> {
        self.entry.as_ref()
    }

    /// How many times a handle has been opened, the first one included.
    pub fn opened(&self) -> u64 {
        self.opened
    }

    /// Samples the owner overwrote before this handle read them.
    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    /// The most recent resolution or open failure, if any.
    pub fn last_error(&self) -> Option<&Error> {
        self.last_error.as_ref()
    }

    /// Drop the current handle; the next access resolves and opens again.
    pub fn invalidate(&mut self) {
        self.handle = None;
        self.entry = None;
    }

    /// The current handle, opening one first when the owner is known.
    /// Never blocks: an unknown owner is queried in the background.
    pub fn handle(&mut self) -> Option<&mut H> {
        self.apply_events();
        if self.handle.is_none() {
            self.try_open();
        }
        self.handle.as_mut()
    }

    /// The current handle, waiting up to `timeout` for an owner.
    pub fn wait_handle(&mut self, timeout: Duration) -> Result<&mut H> {
        let deadline = Instant::now() + timeout;
        while self.handle().is_none() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(self.last_error.take().unwrap_or_else(|| {
                    Error::ResolutionFailed(format!(
                        "topic '{}' has no usable owner after {timeout:?}",
                        self.topic
                    ))
                }));
            }
            self.wait_event(remaining.min(POLL_SLICE));
        }
        Ok(self.handle.as_mut().expect("handle opened above"))
    }

    /// Drop the handle when a directory event changes the followed owner.
    fn apply_events(&mut self) {
        while let Some(event) = self.watch.try_recv() {
            self.apply(event);
        }
    }

    fn wait_event(&mut self, timeout: Duration) {
        if let Some(event) = self.watch.recv_timeout(timeout) {
            self.apply(event);
        }
    }

    fn apply(&mut self, event: DirectoryEvent) {
        let entry = event.entry();
        if entry.topic() != self.topic || entry.exchange() != self.wire.exchange {
            return;
        }
        let Some(current) = &self.entry else {
            self.next_open = Instant::now();
            return;
        };
        let same_owner =
            current.endpoint_id() == entry.endpoint_id() && current.instance() == entry.instance();
        if event.is_live() != same_owner {
            self.invalidate();
            self.next_open = Instant::now();
        }
    }

    fn try_open(&mut self) {
        let now = Instant::now();
        if now < self.next_open {
            return;
        }
        let Some(entry) = self.owner(now) else {
            return;
        };
        let shared = self.agent.shared();
        let qos = self.options.effective_qos(entry.qos().map(Into::into));
        let peer = shared.dial(entry.endpoint_id());
        match (self.open)(&shared.node, peer, &self.topic, qos) {
            Ok(handle) => {
                self.handle = Some(handle);
                self.entry = Some(entry);
                self.opened += 1;
                self.last_error = None;
            }
            Err(error) => {
                self.last_error = Some(error.into());
                self.next_open = now + OPEN_PAUSE;
            }
        }
    }

    /// The usable owner: the local directory first, else a background query.
    fn owner(&mut self, now: Instant) -> Option<TopicEntry> {
        match self.agent.local_owner(&self.topic, self.wire) {
            Ok(Some(entry)) => return Some(entry),
            Ok(None) => {}
            Err(error) => self.last_error = Some(error),
        }
        if let Some(reply) = &self.pending {
            match reply.try_recv() {
                Ok(Ok(entry)) => {
                    self.pending = None;
                    return Some(entry);
                }
                Ok(Err(error)) => {
                    self.pending = None;
                    self.last_error = Some(error);
                }
                Err(mpsc::TryRecvError::Disconnected) => self.pending = None,
                Err(mpsc::TryRecvError::Empty) => return None,
            }
        }
        if now >= self.next_query {
            self.next_query = now + QUERY_PAUSE;
            let budget = self.agent.shared().control_timeout;
            match self.agent.query_owner(
                &self.topic,
                self.wire,
                now + internal_control_timeout(budget),
            ) {
                Ok(reply) => self.pending = Some(reply),
                Err(error) => self.last_error = Some(error),
            }
        }
        None
    }

    /// Run `call` on the current handle, waiting up to `timeout` for one;
    /// a failure drops the handle and retries once against a fresh owner.
    fn retry_once<R>(
        &mut self,
        timeout: Duration,
        mut call: impl FnMut(&mut H) -> peerbus::Result<R>,
    ) -> Result<R> {
        let deadline = Instant::now() + timeout;
        let first = call(self.wait_handle(timeout)?);
        match first {
            Ok(value) => Ok(value),
            Err(_) => {
                self.invalidate();
                let remaining = deadline.saturating_duration_since(Instant::now());
                let handle = self.wait_handle(remaining.max(POLL_SLICE))?;
                call(handle).map_err(Into::into)
            }
        }
    }
}

impl<T: Pod> Follow<Subscriber<T>> {
    /// The next queued sample from the current owner, if any. Samples
    /// overwritten before they were read are skipped and counted in
    /// [`Follow::dropped`].
    pub fn take(&mut self) -> Result<Option<NodeSample<T>>> {
        loop {
            let Some(subscriber) = self.handle() else {
                return Ok(None);
            };
            match subscriber.take() {
                Ok(sample) => return Ok(sample),
                Err(peerbus::Error::Lagged { dropped }) => self.dropped += dropped,
                Err(error) => {
                    self.invalidate();
                    return Err(error.into());
                }
            }
        }
    }

    /// Wait up to `timeout` for the next sample, following owner changes meanwhile.
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Option<NodeSample<T>>> {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let slice = remaining.min(POLL_SLICE);
            match self.handle() {
                Some(subscriber) => match subscriber.recv_timeout(slice) {
                    Ok(Some(sample)) => return Ok(Some(sample)),
                    Ok(None) => {}
                    Err(peerbus::Error::Lagged { dropped }) => self.dropped += dropped,
                    Err(error) => {
                        self.invalidate();
                        return Err(error.into());
                    }
                },
                None => self.wait_event(slice),
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
        }
    }
}

impl<Req: Pod, Res: Pod> Follow<ReqClient<Req, Res>> {
    /// Call the current owner, waiting up to `timeout` for one.
    pub fn call(&mut self, request: &Req, timeout: Duration) -> Result<ResSample<Res>> {
        self.retry_once(timeout, |client| client.call(request))
    }
}

impl Agent {
    /// Subscribe and keep following the topic's owner (see [`Follow`]).
    pub fn subscribe_follow<T: Pod>(
        &self,
        topic: &str,
        options: ClientOptions,
    ) -> Result<Follow<Subscriber<T>>> {
        let open: Opener<Subscriber<T>> =
            Box::new(|node, peer, topic, qos| node.subscriber_with_qos::<T>(peer, topic, qos));
        Follow::new(self, topic, Wire::stream::<T>(), options, open)
    }

    /// Open a req/res client that follows the service's owner.
    pub fn req_client_follow<Req: Pod, Res: Pod>(
        &self,
        topic: &str,
        options: ClientOptions,
    ) -> Result<Follow<ReqClient<Req, Res>>> {
        let open: Opener<ReqClient<Req, Res>> = Box::new(|node, peer, topic, qos| {
            node.req_client_with_qos::<Req, Res>(peer, topic, qos)
        });
        let wire = Wire::pair::<Req, Res>(ExchangeKind::ReqRes);
        Follow::new(self, topic, wire, options, open)
    }

    /// Open a que/ans client that follows the service's owner.
    pub fn que_client_follow<Que: Pod, Ans: Pod>(
        &self,
        topic: &str,
        options: ClientOptions,
    ) -> Result<Follow<QueClient<Que, Ans>>> {
        let open: Opener<QueClient<Que, Ans>> = Box::new(|node, peer, topic, qos| {
            node.que_client_with_qos::<Que, Ans>(peer, topic, qos)
        });
        let wire = Wire::pair::<Que, Ans>(ExchangeKind::QueAns);
        Follow::new(self, topic, wire, options, open)
    }

    /// Open a put/ack client that follows the service's owner.
    pub fn put_client_follow<Put: Pod, Ack: Pod>(
        &self,
        topic: &str,
        options: ClientOptions,
    ) -> Result<Follow<PutClient<Put, Ack>>> {
        let open: Opener<PutClient<Put, Ack>> = Box::new(|node, peer, topic, qos| {
            node.put_client_with_qos::<Put, Ack>(peer, topic, qos)
        });
        let wire = Wire::pair::<Put, Ack>(ExchangeKind::PutAck);
        Follow::new(self, topic, wire, options, open)
    }

    /// Open a pip client that follows the service's owner.
    pub fn pip_client_follow<ClientMsg: Pod, ServerMsg: Pod>(
        &self,
        topic: &str,
        options: ClientOptions,
    ) -> Result<Follow<PipClient<ClientMsg, ServerMsg>>> {
        let open: Opener<PipClient<ClientMsg, ServerMsg>> = Box::new(|node, peer, topic, qos| {
            node.pip_client_with_qos::<ClientMsg, ServerMsg>(peer, topic, qos)
        });
        let wire = Wire::pair::<ClientMsg, ServerMsg>(ExchangeKind::Pip);
        Follow::new(self, topic, wire, options, open)
    }
}
