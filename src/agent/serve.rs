use peerbus::{AckServer, AnsServer, PutSample, QueSample, ReqSample, ReqServer};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::error::Result;

use super::core::Agent;
use super::exchange::Pod;
use super::options::{ClientOptions, HostOptions};

/// Longest a service thread waits for a request before checking for shutdown.
pub(crate) const SERVICE_POLL: Duration = Duration::from_millis(20);

/// Decode a full datapod value from a sample's header and payload.
pub fn decode<T: Pod + datapod::DataPodDecode>(header: &T::Header, payload: &[u8]) -> Result<T> {
    Ok(T::from_wire_parts(*header, payload.to_vec())?)
}

/// Answer req/res requests with a closure.
pub trait ServeRequests<Req: Pod, Res: Pod> {
    /// Answer every queued request; returns how many were answered.
    fn serve_pending(&mut self, handler: impl FnMut(&ReqSample<Req>) -> Res) -> Result<usize>;

    /// Wait up to `timeout` for a request, then answer it and every other queued one.
    fn serve_timeout(
        &mut self,
        timeout: Duration,
        handler: impl FnMut(&ReqSample<Req>) -> Res,
    ) -> Result<usize>;
}

impl<Req: Pod, Res: Pod> ServeRequests<Req, Res> for ReqServer<Req, Res> {
    fn serve_pending(&mut self, mut handler: impl FnMut(&ReqSample<Req>) -> Res) -> Result<usize> {
        let mut served = 0;
        while let Some((request, reply)) = self.take()? {
            reply.respond(&handler(&request))?;
            served += 1;
        }
        Ok(served)
    }

    fn serve_timeout(
        &mut self,
        timeout: Duration,
        mut handler: impl FnMut(&ReqSample<Req>) -> Res,
    ) -> Result<usize> {
        let Some((request, reply)) = self.recv_timeout(timeout)? else {
            return Ok(0);
        };
        reply.respond(&handler(&request))?;
        Ok(1 + self.serve_pending(&mut handler)?)
    }
}

/// Answer que/ans queries with a closure returning the answer items.
pub trait ServeQueries<Que: Pod, Ans: Pod> {
    /// Answer every queued query; returns how many were answered.
    fn serve_pending<I: IntoIterator<Item = Ans>>(
        &mut self,
        handler: impl FnMut(&QueSample<Que>) -> I,
    ) -> Result<usize>;

    /// Wait up to `timeout` for a query, then answer it and every other queued one.
    fn serve_timeout<I: IntoIterator<Item = Ans>>(
        &mut self,
        timeout: Duration,
        handler: impl FnMut(&QueSample<Que>) -> I,
    ) -> Result<usize>;
}

impl<Que: Pod, Ans: Pod> ServeQueries<Que, Ans> for AnsServer<Que, Ans> {
    fn serve_pending<I: IntoIterator<Item = Ans>>(
        &mut self,
        mut handler: impl FnMut(&QueSample<Que>) -> I,
    ) -> Result<usize> {
        let mut served = 0;
        while let Some((query, mut answers)) = self.take()? {
            for answer in handler(&query) {
                answers.send(&answer)?;
            }
            answers.finish()?;
            served += 1;
        }
        Ok(served)
    }

    fn serve_timeout<I: IntoIterator<Item = Ans>>(
        &mut self,
        timeout: Duration,
        mut handler: impl FnMut(&QueSample<Que>) -> I,
    ) -> Result<usize> {
        let Some((query, mut answers)) = self.recv_timeout(timeout)? else {
            return Ok(0);
        };
        for answer in handler(&query) {
            answers.send(&answer)?;
        }
        answers.finish()?;
        Ok(1 + ServeQueries::serve_pending(self, &mut handler)?)
    }
}

/// Acknowledge put/ack uploads with a closure over every uploaded item.
pub trait ServeUploads<Put: Pod, Ack: Pod> {
    /// Acknowledge every queued upload; returns how many were acknowledged.
    fn serve_pending(&mut self, handler: impl FnMut(Vec<PutSample<Put>>) -> Ack) -> Result<usize>;
}

impl<Put: Pod, Ack: Pod> ServeUploads<Put, Ack> for AckServer<Put, Ack> {
    fn serve_pending(
        &mut self,
        mut handler: impl FnMut(Vec<PutSample<Put>>) -> Ack,
    ) -> Result<usize> {
        let mut served = 0;
        while let Some(mut puts) = self.take()? {
            let mut items = Vec::new();
            while let Some(item) = puts.next()? {
                items.push(item);
            }
            puts.ack(&handler(items))?;
            served += 1;
        }
        Ok(served)
    }
}

/// A hosted service answered on its own thread. Dropping it stops the
/// thread, which drops the server and withdraws its record.
pub struct Service {
    topic: String,
    stop: Arc<AtomicBool>,
    served: Arc<AtomicU64>,
    join: Option<JoinHandle<()>>,
}

impl Service {
    pub(crate) fn spawn<S: Send + 'static>(
        topic: &str,
        mut server: S,
        mut step: impl FnMut(&mut S) -> Result<usize> + Send + 'static,
    ) -> Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let served = Arc::new(AtomicU64::new(0));
        let (thread_stop, thread_served) = (stop.clone(), served.clone());
        let name = topic.to_string();
        let join = std::thread::Builder::new()
            .name(format!("agentio-serve{topic}"))
            .spawn(move || {
                while !thread_stop.load(Ordering::Relaxed) {
                    match step(&mut server) {
                        Ok(count) => {
                            thread_served.fetch_add(count as u64, Ordering::Relaxed);
                        }
                        Err(error) => {
                            tracing::warn!(topic = %name, %error, "agentio service step failed");
                            std::thread::sleep(SERVICE_POLL);
                        }
                    }
                }
            })?;
        Ok(Self {
            topic: topic.to_string(),
            stop,
            served,
            join: Some(join),
        })
    }

    /// The served topic.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Requests, queries or uploads answered so far.
    pub fn served(&self) -> u64 {
        self.served.load(Ordering::Relaxed)
    }

    /// Whether the service thread is still running.
    pub fn is_running(&self) -> bool {
        self.join.as_ref().is_some_and(|join| !join.is_finished())
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(join) = self.join.take()
            && join.join().is_err()
        {
            tracing::error!(topic = %self.topic, "agentio service thread panicked");
        }
    }
}

impl Agent {
    /// Serve a req/res topic on its own thread with a handler over decoded
    /// requests. A request that does not decode is left unanswered.
    pub fn serve<Req, Res>(
        &self,
        topic: &str,
        handler: impl FnMut(Req) -> Res + Send + 'static,
    ) -> Result<Service>
    where
        Req: Pod + datapod::DataPodDecode,
        Res: Pod,
    {
        self.serve_with(topic, &HostOptions::default(), handler)
    }

    /// [`Agent::serve`] with explicit host options.
    pub fn serve_with<Req, Res>(
        &self,
        topic: &str,
        options: &HostOptions,
        mut handler: impl FnMut(Req) -> Res + Send + 'static,
    ) -> Result<Service>
    where
        Req: Pod + datapod::DataPodDecode,
        Res: Pod,
    {
        let server = self.req_server_with::<Req, Res>(topic, options)?;
        Service::spawn(topic, server, move |server| {
            let Some((request, reply)) = server.recv_timeout(SERVICE_POLL)? else {
                return Ok(0);
            };
            let served = match decode::<Req>(request.header(), request.payload()) {
                Ok(request) => {
                    reply.respond(&handler(request))?;
                    1
                }
                Err(error) => {
                    tracing::debug!(%error, "agentio service dropped an undecodable request");
                    0
                }
            };
            Ok(served)
        })
    }

    /// Serve a que/ans topic on its own thread with a handler over decoded queries.
    pub fn serve_queries<Que, Ans, I>(
        &self,
        topic: &str,
        mut handler: impl FnMut(Que) -> I + Send + 'static,
    ) -> Result<Service>
    where
        Que: Pod + datapod::DataPodDecode,
        Ans: Pod,
        I: IntoIterator<Item = Ans>,
    {
        let server = self.que_server::<Que, Ans>(topic)?;
        Service::spawn(topic, server, move |server| {
            ServeQueries::serve_timeout(&mut **server, SERVICE_POLL, |query| {
                decode::<Que>(query.header(), query.payload())
                    .map(&mut handler)
                    .into_iter()
                    .flatten()
                    .collect::<Vec<_>>()
            })
        })
    }

    /// Serve a put/ack topic on its own thread with a handler over decoded upload items.
    pub fn serve_uploads<Put, Ack>(
        &self,
        topic: &str,
        mut handler: impl FnMut(Vec<Put>) -> Ack + Send + 'static,
    ) -> Result<Service>
    where
        Put: Pod + datapod::DataPodDecode,
        Ack: Pod,
    {
        let server = self.put_server::<Put, Ack>(topic)?;
        Service::spawn(topic, server, move |server| {
            let served = ServeUploads::serve_pending(&mut **server, |items| {
                let items = items
                    .iter()
                    .filter_map(|item| decode::<Put>(item.header(), item.payload()).ok())
                    .collect();
                handler(items)
            })?;
            if served == 0 {
                std::thread::sleep(SERVICE_POLL);
            }
            Ok(served)
        })
    }

    /// Resolve `topic`, waiting up to `timeout` for its owner, send one
    /// request and decode the response.
    pub fn call<Req, Res>(&self, topic: &str, request: &Req, timeout: Duration) -> Result<Res>
    where
        Req: Pod,
        Res: Pod + datapod::DataPodDecode,
    {
        let options = ClientOptions::new().wait(timeout);
        let mut client = self.req_client_with::<Req, Res>(topic, &options)?;
        let response = client.call(request)?;
        decode::<Res>(response.header(), response.payload())
    }

    /// Resolve `topic`, send one query and decode every answer.
    pub fn query<Que, Ans>(&self, topic: &str, query: &Que, timeout: Duration) -> Result<Vec<Ans>>
    where
        Que: Pod,
        Ans: Pod + datapod::DataPodDecode,
    {
        let options = ClientOptions::new().wait(timeout);
        let mut client = self.que_client_with::<Que, Ans>(topic, &options)?;
        let mut answers = client.send(query)?;
        let mut decoded = Vec::new();
        while let Some(answer) = answers.next()? {
            decoded.push(decode::<Ans>(answer.header(), answer.payload())?);
        }
        Ok(decoded)
    }

    /// Resolve `topic`, upload `items` and decode the acknowledgement.
    pub fn upload<Put, Ack>(&self, topic: &str, items: &[Put], timeout: Duration) -> Result<Ack>
    where
        Put: Pod,
        Ack: Pod + datapod::DataPodDecode,
    {
        let options = ClientOptions::new().wait(timeout);
        let mut client = self.put_client_with::<Put, Ack>(topic, &options)?;
        let mut sender = client.open()?;
        for item in items {
            sender.send(item)?;
        }
        let ack = sender.finish()?;
        decode::<Ack>(ack.header(), ack.payload())
    }
}
