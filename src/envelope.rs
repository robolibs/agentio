//! Values carried in [`DatapodMsg`] envelopes. An envelope keeps the inner
//! value's datapod type hash next to its wire bytes, so Rust, Python and C
//! peers that share a canonical datapod name exchange values over one
//! transport type. Every `*_packed` method packs on send and unpacks,
//! checking the type hash, on receive.

use datapod::{DataPod, DataPodDecode, DataPodValidate, LeWireHeader, WireMessage};
use peerbus::{
    AckSample, AnsSample, AnsServer, DatapodMsg, NodeSample, PipSample, Publisher, PutSample,
    QueClient, QueSample, ReqClient, ReqReplyToken, ReqSample, ReqServer, ResSample, Subscriber,
};
use std::time::{Duration, Instant};

use crate::agent::{
    Agent, ClientOptions, Follow, HostOptions, PrefixSubscriber, SERVICE_POLL, Service,
};
use crate::error::Result;

/// A datapod value that can travel in an envelope.
pub trait Message:
    DataPod<Header: LeWireHeader> + DataPodDecode + DataPodValidate + 'static
{
}

impl<T> Message for T where
    T: DataPod<Header: LeWireHeader> + DataPodDecode + DataPodValidate + 'static
{
}

/// Pack a value into an envelope.
pub fn pack<T: Message>(value: &T) -> Result<DatapodMsg> {
    let message = datapod::try_to_wire_message(value)?;
    Ok(DatapodMsg::new(message.type_hash, message.bytes))
}

/// Unpack a value from an envelope's type hash and wire bytes.
pub fn unpack<T: Message>(type_hash: u64, wire: &[u8]) -> Result<T> {
    Ok(datapod::from_wire_message(&WireMessage {
        type_hash,
        bytes: wire.to_vec(),
    })?)
}

/// A received envelope sample that unpacks into its inner value.
pub trait Unpack {
    /// Unpack the inner value, failing when it is not a `T`.
    fn unpack<T: Message>(&self) -> Result<T>;
}

impl Unpack for DatapodMsg {
    fn unpack<T: Message>(&self) -> Result<T> {
        unpack(self.type_hash(), self.wire())
    }
}

macro_rules! impl_unpack {
    ($($sample:ident),*) => {$(
        impl Unpack for $sample<DatapodMsg> {
            fn unpack<T: Message>(&self) -> Result<T> {
                unpack(self.header().type_hash, self.payload())
            }
        }
    )*};
}

impl_unpack!(
    NodeSample, ReqSample, ResSample, QueSample, AnsSample, PutSample, AckSample, PipSample
);

/// Publish values packed into envelopes.
pub trait SendPacked {
    /// Pack and publish one value.
    fn send_packed<T: Message>(&mut self, value: &T) -> Result<u64>;
}

impl SendPacked for Publisher<DatapodMsg> {
    fn send_packed<T: Message>(&mut self, value: &T) -> Result<u64> {
        Ok(self.send(&pack(value)?)?)
    }
}

/// Receive values from envelope subscriptions. Samples overwritten before
/// they were read are skipped.
pub trait RecvPacked {
    /// The next queued value, if any.
    fn take_packed<T: Message>(&mut self) -> Result<Option<T>>;

    /// Wait up to `timeout` for the next value.
    fn recv_packed<T: Message>(&mut self, timeout: Duration) -> Result<Option<T>>;
}

impl RecvPacked for Subscriber<DatapodMsg> {
    fn take_packed<T: Message>(&mut self) -> Result<Option<T>> {
        loop {
            match self.take() {
                Ok(sample) => return sample.map(|sample| sample.unpack()).transpose(),
                Err(peerbus::Error::Lagged { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    fn recv_packed<T: Message>(&mut self, timeout: Duration) -> Result<Option<T>> {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.recv_timeout(remaining) {
                Ok(sample) => return sample.map(|sample| sample.unpack()).transpose(),
                Err(peerbus::Error::Lagged { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
}

impl RecvPacked for Follow<Subscriber<DatapodMsg>> {
    fn take_packed<T: Message>(&mut self) -> Result<Option<T>> {
        self.take()?.map(|sample| sample.unpack()).transpose()
    }

    fn recv_packed<T: Message>(&mut self, timeout: Duration) -> Result<Option<T>> {
        self.recv_timeout(timeout)?
            .map(|sample| sample.unpack())
            .transpose()
    }
}

impl PrefixSubscriber<DatapodMsg> {
    /// The next queued value of any member, with its topic.
    pub fn take_packed<T: Message>(&mut self) -> Result<Option<(String, T)>> {
        self.take()?
            .map(|(topic, sample)| Ok((topic, sample.unpack()?)))
            .transpose()
    }

    /// Wait up to `timeout` for the next value of any member.
    pub fn recv_packed<T: Message>(&mut self, timeout: Duration) -> Result<Option<(String, T)>> {
        self.recv_timeout(timeout)?
            .map(|(topic, sample)| Ok((topic, sample.unpack()?)))
            .transpose()
    }
}

/// Call envelope services with packed values.
pub trait CallPacked {
    /// Send one packed request and unpack the response.
    fn call_packed<Req: Message, Res: Message>(&mut self, request: &Req) -> Result<Res>;
}

impl CallPacked for ReqClient<DatapodMsg, DatapodMsg> {
    fn call_packed<Req: Message, Res: Message>(&mut self, request: &Req) -> Result<Res> {
        self.call(&pack(request)?)?.unpack()
    }
}

impl Follow<ReqClient<DatapodMsg, DatapodMsg>> {
    /// Call the current owner with a packed request, waiting up to `timeout` for one.
    pub fn call_packed<Req: Message, Res: Message>(
        &mut self,
        request: &Req,
        timeout: Duration,
    ) -> Result<Res> {
        self.call(&pack(request)?, timeout)?.unpack()
    }
}

/// Query envelope services with packed values.
pub trait QueryPacked {
    /// Send one packed query and unpack every answer.
    fn query_packed<Que: Message, Ans: Message>(&mut self, query: &Que) -> Result<Vec<Ans>>;
}

impl QueryPacked for QueClient<DatapodMsg, DatapodMsg> {
    fn query_packed<Que: Message, Ans: Message>(&mut self, query: &Que) -> Result<Vec<Ans>> {
        let mut answers = self.send(&pack(query)?)?;
        let mut unpacked = Vec::new();
        while let Some(answer) = answers.next()? {
            unpacked.push(answer.unpack()?);
        }
        Ok(unpacked)
    }
}

/// Answer envelope requests with a closure over unpacked values. A
/// request that does not unpack as `Req` is left unanswered.
pub trait ServePacked {
    /// Answer every queued request; returns how many were answered.
    fn serve_packed<Req: Message, Res: Message>(
        &mut self,
        handler: impl FnMut(Req) -> Res,
    ) -> Result<usize>;

    /// Pack `response` and answer the request whose token
    /// `take_message` handed out.
    fn respond_packed<Res: Message>(&mut self, token: ReqReplyToken, response: &Res) -> Result<()>;
}

impl ServePacked for ReqServer<DatapodMsg, DatapodMsg> {
    fn serve_packed<Req: Message, Res: Message>(
        &mut self,
        mut handler: impl FnMut(Req) -> Res,
    ) -> Result<usize> {
        let mut served = 0;
        while let Some((request, reply)) = self.take()? {
            if respond(&request, reply, &mut handler)? {
                served += 1;
            }
        }
        Ok(served)
    }

    fn respond_packed<Res: Message>(&mut self, token: ReqReplyToken, response: &Res) -> Result<()> {
        Ok(self.respond_pending(token, &pack(response)?)?)
    }
}

/// Answer envelope queries with a closure returning unpacked answers. A
/// query that does not unpack as `Que` is finished with no answers.
pub trait AnswerPacked {
    /// Answer every queued query; returns how many were answered.
    fn answer_packed<Que: Message, Ans: Message, I: IntoIterator<Item = Ans>>(
        &mut self,
        handler: impl FnMut(Que) -> I,
    ) -> Result<usize>;
}

impl AnswerPacked for AnsServer<DatapodMsg, DatapodMsg> {
    fn answer_packed<Que: Message, Ans: Message, I: IntoIterator<Item = Ans>>(
        &mut self,
        mut handler: impl FnMut(Que) -> I,
    ) -> Result<usize> {
        let mut served = 0;
        while let Some((query, mut answers)) = self.take()? {
            match query.unpack::<Que>() {
                Ok(query) => {
                    for answer in handler(query) {
                        answers.send(&pack(&answer)?)?;
                    }
                }
                Err(error) => tracing::debug!(%error, "agentio dropped an unpackable query"),
            }
            answers.finish()?;
            served += 1;
        }
        Ok(served)
    }
}

/// Unpack one request and answer it; `false` when it did not unpack.
fn respond<Req: Message, Res: Message>(
    request: &ReqSample<DatapodMsg>,
    reply: peerbus::ReqReply<'_, DatapodMsg, DatapodMsg>,
    handler: &mut impl FnMut(Req) -> Res,
) -> Result<bool> {
    match request.unpack::<Req>() {
        Ok(request) => {
            reply.respond(&pack(&handler(request))?)?;
            Ok(true)
        }
        Err(error) => {
            tracing::debug!(%error, "agentio dropped an unpackable request");
            Ok(false)
        }
    }
}

impl Agent {
    /// Resolve an envelope service, waiting up to `timeout` for its owner,
    /// and call it once with a packed request.
    pub fn call_packed<Req: Message, Res: Message>(
        &self,
        topic: &str,
        request: &Req,
        timeout: Duration,
    ) -> Result<Res> {
        let options = ClientOptions::new().wait(timeout);
        let mut client = self.req_client_with::<DatapodMsg, DatapodMsg>(topic, &options)?;
        client.call_packed(request)
    }

    /// Resolve an envelope query service and unpack every answer.
    pub fn query_packed<Que: Message, Ans: Message>(
        &self,
        topic: &str,
        query: &Que,
        timeout: Duration,
    ) -> Result<Vec<Ans>> {
        let options = ClientOptions::new().wait(timeout);
        let mut client = self.que_client_with::<DatapodMsg, DatapodMsg>(topic, &options)?;
        client.query_packed(query)
    }

    /// Serve an envelope req/res topic on its own thread (see [`ServePacked`]).
    pub fn serve_packed<Req: Message, Res: Message>(
        &self,
        topic: &str,
        options: &HostOptions,
        mut handler: impl FnMut(Req) -> Res + Send + 'static,
    ) -> Result<Service> {
        let server = self.req_server_with::<DatapodMsg, DatapodMsg>(topic, options)?;
        Service::spawn(topic, server, move |server| {
            let Some((request, reply)) = server.recv_timeout(SERVICE_POLL)? else {
                return Ok(0);
            };
            Ok(usize::from(respond(&request, reply, &mut handler)?)
                + server.serve_packed(&mut handler)?)
        })
    }

    /// Serve an envelope que/ans topic on its own thread (see [`AnswerPacked`]).
    pub fn answer_packed<Que, Ans, I>(
        &self,
        topic: &str,
        options: &HostOptions,
        mut handler: impl FnMut(Que) -> I + Send + 'static,
    ) -> Result<Service>
    where
        Que: Message,
        Ans: Message,
        I: IntoIterator<Item = Ans>,
    {
        let server = self.que_server_with::<DatapodMsg, DatapodMsg>(topic, options)?;
        Service::spawn(topic, server, move |server| {
            let served = server.answer_packed(&mut handler)?;
            if served == 0 {
                std::thread::sleep(SERVICE_POLL);
            }
            Ok(served)
        })
    }
}
