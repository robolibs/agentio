//! Async wrappers, behind the `async` feature. agentio and peerbus are
//! blocking, and peerbus drives its own runtime with `block_on`, which
//! panics on an async worker thread. Build agents with
//! [`AgentBuilder::build_async`] and make every call through
//! [`Agent::blocking`] or an [`Async`](crate::aio::Async) wrapper; dropping agents and handles
//! is safe anywhere. A handle moves into the blocking task for the duration
//! of one call: cancelling that call's future loses the handle, and later
//! calls on the wrapper return an error.

use peerbus::{Publisher, ReqClient, Subscriber};
use std::time::Duration;

use crate::agent::{Agent, AgentBuilder, ClientOptions, Follow, Pod, Registered, decode};
use crate::directory::{DirectoryEvent, DirectoryWatch, TopicEntry};
use crate::error::{Error, Result};

/// A blocking handle driven from async code.
pub struct Async<H> {
    handle: Option<H>,
}

impl<H: Send + 'static> Async<H> {
    /// Wrap a handle.
    pub fn new(handle: H) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    /// The handle, unless a cancelled call lost it.
    pub fn get_mut(&mut self) -> Option<&mut H> {
        self.handle.as_mut()
    }

    /// Unwrap the handle, unless a cancelled call lost it.
    pub fn into_inner(self) -> Option<H> {
        self.handle
    }

    /// Run `call` on the handle on the blocking pool.
    pub async fn run<R: Send + 'static>(
        &mut self,
        call: impl FnOnce(&mut H) -> R + Send + 'static,
    ) -> Result<R> {
        let mut handle = self
            .handle
            .take()
            .ok_or_else(|| Error::ControlPlane("handle lost by a cancelled call".to_string()))?;
        let (handle, output) = tokio::task::spawn_blocking(move || {
            let output = call(&mut handle);
            (handle, output)
        })
        .await
        .map_err(|error| Error::ControlPlane(error.to_string()))?;
        self.handle = Some(handle);
        Ok(output)
    }
}

impl<T: Pod + Send> Async<Registered<Publisher<T>>> {
    /// Publish one value.
    pub async fn send(&mut self, value: T) -> Result<u64> {
        self.run(move |publisher| publisher.send(&value).map_err(Error::from))
            .await?
    }
}

impl<T: Pod + datapod::DataPodDecode + Send> Async<Subscriber<T>> {
    /// Wait up to `timeout` for the next sample and decode it.
    pub async fn recv(&mut self, timeout: Duration) -> Result<Option<T>> {
        self.run(move |subscriber| match subscriber.recv_timeout(timeout)? {
            Some(sample) => decode::<T>(sample.header(), sample.payload()).map(Some),
            None => Ok(None),
        })
        .await?
    }
}

impl<T: Pod + datapod::DataPodDecode + Send> Async<Follow<Subscriber<T>>> {
    /// Wait up to `timeout` for the next sample from the current owner and decode it.
    pub async fn recv(&mut self, timeout: Duration) -> Result<Option<T>> {
        self.run(move |follow| match follow.recv_timeout(timeout)? {
            Some(sample) => decode::<T>(sample.header(), sample.payload()).map(Some),
            None => Ok(None),
        })
        .await?
    }
}

impl<Req, Res> Async<ReqClient<Req, Res>>
where
    Req: Pod + Send,
    Res: Pod + datapod::DataPodDecode + Send,
{
    /// Send one request and decode the response.
    pub async fn call(&mut self, request: Req) -> Result<Res> {
        self.run(move |client| {
            let response = client.call(&request)?;
            decode::<Res>(response.header(), response.payload())
        })
        .await?
    }
}

impl Async<DirectoryWatch> {
    /// Wait up to `timeout` for the next directory event.
    pub async fn next(&mut self, timeout: Duration) -> Result<Option<DirectoryEvent>> {
        self.run(move |watch| watch.recv_timeout(timeout)).await
    }
}

impl AgentBuilder {
    /// [`AgentBuilder::build`] on tokio's blocking pool.
    pub async fn build_async(self) -> Result<Agent> {
        tokio::task::spawn_blocking(move || self.build())
            .await
            .map_err(|error| Error::ControlPlane(error.to_string()))?
    }
}

impl Agent {
    /// Run a blocking agent call on tokio's blocking pool.
    pub async fn blocking<R: Send + 'static>(
        &self,
        call: impl FnOnce(&Agent) -> R + Send + 'static,
    ) -> Result<R> {
        let agent = self.clone();
        tokio::task::spawn_blocking(move || call(&agent))
            .await
            .map_err(|error| Error::ControlPlane(error.to_string()))
    }

    /// Resolve and subscribe without blocking the runtime.
    pub async fn subscribe_async<T: Pod + Send>(
        &self,
        topic: &str,
        options: ClientOptions,
    ) -> Result<Async<Subscriber<T>>> {
        let topic = topic.to_string();
        let subscriber = self
            .blocking(move |agent| agent.subscribe_with::<T>(&topic, &options))
            .await??;
        Ok(Async::new(subscriber))
    }

    /// Subscribe with a [`Follow`] handle without blocking the runtime.
    pub async fn subscribe_follow_async<T: Pod + Send>(
        &self,
        topic: &str,
        options: ClientOptions,
    ) -> Result<Async<Follow<Subscriber<T>>>> {
        let topic = topic.to_string();
        let follow = self
            .blocking(move |agent| agent.subscribe_follow::<T>(&topic, options))
            .await??;
        Ok(Async::new(follow))
    }

    /// Resolve and open a req/res client without blocking the runtime.
    pub async fn req_client_async<Req: Pod + Send, Res: Pod + Send>(
        &self,
        topic: &str,
        options: ClientOptions,
    ) -> Result<Async<ReqClient<Req, Res>>> {
        let topic = topic.to_string();
        let client = self
            .blocking(move |agent| agent.req_client_with::<Req, Res>(&topic, &options))
            .await??;
        Ok(Async::new(client))
    }

    /// [`Agent::call`] without blocking the runtime.
    pub async fn call_async<Req, Res>(
        &self,
        topic: &str,
        request: Req,
        timeout: Duration,
    ) -> Result<Res>
    where
        Req: Pod + Send,
        Res: Pod + datapod::DataPodDecode + Send,
    {
        let topic = topic.to_string();
        self.blocking(move |agent| agent.call::<Req, Res>(&topic, &request, timeout))
            .await?
    }

    /// [`Agent::wait_for_topic`] without blocking the runtime.
    pub async fn wait_for_topic_async(&self, topic: &str, timeout: Duration) -> Result<TopicEntry> {
        let topic = topic.to_string();
        self.blocking(move |agent| agent.wait_for_topic(&topic, timeout))
            .await?
    }

    /// [`Agent::watch`] wrapped for async event reads.
    pub fn watch_async(&self, prefix: &str) -> Result<Async<DirectoryWatch>> {
        Ok(Async::new(self.watch(prefix)?))
    }
}
