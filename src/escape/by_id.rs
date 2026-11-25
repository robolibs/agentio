use peerbus::{
    EndpointId, Node, Peer, PipClient, PutClient, QueClient, ReqClient, Subscriber, TopicQos,
};
use std::fmt;

use crate::agent::Pod;
use crate::error::Result;
use crate::naming::normalize_topic;

/// Escape hatch for invoking peerbus operations directly against a specific `EndpointId`,
/// bypassing topic resolution within the Agent directory.
#[derive(Clone)]
pub struct ById<'a> {
    node: &'a Node,
    peer: Peer,
}

impl<'a> fmt::Debug for ById<'a> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ById")
            .field("peer_id", &self.peer.endpoint_id)
            .field("addr", &self.peer.addr)
            .finish()
    }
}

impl<'a> ById<'a> {
    /// Create a direct-addressed view over a Node and peer identifier.
    pub fn new(node: &'a Node, peer_id: EndpointId) -> Self {
        Self::with_peer(
            node,
            Peer {
                endpoint_id: peer_id,
                addr: None,
            },
        )
    }

    /// Create a direct-addressed view over a Node and a peer with an optional dial address.
    pub fn with_peer(node: &'a Node, peer: Peer) -> Self {
        Self { node, peer }
    }

    /// Return the target `EndpointId`.
    pub fn endpoint_id(&self) -> EndpointId {
        self.peer.endpoint_id
    }

    /// Return the dial address used for the target, if one is known.
    pub fn addr(&self) -> Option<&peerbus::EndpointAddr> {
        self.peer.addr.as_ref()
    }

    /// Subscribe to `topic` hosted by the target `EndpointId` directly.
    pub fn subscribe<T: Pod>(&self, topic: &str) -> Result<Subscriber<T>> {
        self.subscribe_with_qos(topic, TopicQos::default())
    }

    /// Subscribe directly with explicit transport QoS.
    pub fn subscribe_with_qos<T: Pod>(&self, topic: &str, qos: TopicQos) -> Result<Subscriber<T>> {
        let topic = normalize_topic(topic)?;
        Ok(self
            .node
            .subscriber_with_qos::<T>(self.peer.clone(), &topic, qos)?)
    }

    /// Open a req/res client targeting `topic` hosted by the target `EndpointId` directly.
    pub fn req_client<Req: Pod, Res: Pod>(&self, topic: &str) -> Result<ReqClient<Req, Res>> {
        let topic = normalize_topic(topic)?;
        Ok(self
            .node
            .req_client::<Req, Res>(self.peer.clone(), &topic)?)
    }

    /// Open a queue client targeting `topic` on the target `EndpointId` directly.
    pub fn que_client<Que: Pod, Ans: Pod>(&self, topic: &str) -> Result<QueClient<Que, Ans>> {
        let topic = normalize_topic(topic)?;
        Ok(self
            .node
            .que_client::<Que, Ans>(self.peer.clone(), &topic)?)
    }

    /// Open a put/ack client targeting `topic` on the target `EndpointId` directly.
    pub fn put_client<Put: Pod, Ack: Pod>(&self, topic: &str) -> Result<PutClient<Put, Ack>> {
        let topic = normalize_topic(topic)?;
        Ok(self
            .node
            .put_client::<Put, Ack>(self.peer.clone(), &topic)?)
    }

    /// Open a pip client targeting `topic` on the target `EndpointId` directly.
    pub fn pip_client<ClientMsg: Pod, ServerMsg: Pod>(
        &self,
        topic: &str,
    ) -> Result<PipClient<ClientMsg, ServerMsg>> {
        let topic = normalize_topic(topic)?;
        Ok(self
            .node
            .pip_client::<ClientMsg, ServerMsg>(self.peer.clone(), &topic)?)
    }
}
