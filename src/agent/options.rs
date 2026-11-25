use peerbus::{EndpointId, TopicQos};
use std::time::Duration;

/// How a client handle resolves and opens a topic.
#[derive(Debug, Clone, Default)]
pub struct ClientOptions {
    pub(crate) qos: Option<TopicQos>,
    pub(crate) wait: Option<Duration>,
}

impl ClientOptions {
    /// Default options: the host's advertised QoS and no waiting.
    pub fn new() -> Self {
        Self::default()
    }

    /// Open with this transport QoS instead of the one the host advertises.
    pub fn qos(mut self, qos: TopicQos) -> Self {
        self.qos = Some(qos);
        self
    }

    /// Keep resolving for up to `timeout` while the topic has no usable owner yet.
    pub fn wait(mut self, timeout: Duration) -> Self {
        self.wait = Some(timeout);
        self
    }

    /// The QoS a client opens with, given what the host advertises.
    pub(crate) fn effective_qos(&self, advertised: Option<TopicQos>) -> TopicQos {
        self.qos.or(advertised).unwrap_or_default()
    }
}

/// How a hosted handle is opened and advertised.
#[derive(Debug, Clone, Default)]
pub struct HostOptions {
    pub(crate) qos: Option<TopicQos>,
    pub(crate) meta: Vec<(String, String)>,
    pub(crate) standby: bool,
    pub(crate) allow_only: Option<Vec<EndpointId>>,
}

impl HostOptions {
    /// Default options: peerbus default QoS, no metadata.
    pub fn new() -> Self {
        Self::default()
    }

    /// Host with this transport QoS and advertise it in the signed record,
    /// so clients that set none open with the same QoS.
    pub fn qos(mut self, qos: TopicQos) -> Self {
        self.qos = Some(qos);
        self
    }

    /// Attach one descriptive key/value pair to the signed record.
    pub fn meta(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        let key = key.into();
        self.meta.retain(|(existing, _)| existing != &key);
        self.meta.push((key, value.into()));
        self
    }

    /// Host as a standby when another live owner holds the topic: the
    /// handle opens now and its record is claimed once no live owner record
    /// remains in the local directory.
    pub fn standby(mut self) -> Self {
        self.standby = true;
        self
    }

    /// Accept remote connections for this topic only from these peers.
    /// Enforced on QUIC; same-host shared memory is not authenticated.
    pub fn allow_only(mut self, peers: impl IntoIterator<Item = EndpointId>) -> Self {
        self.allow_only = Some(peers.into_iter().collect());
        self
    }
}
