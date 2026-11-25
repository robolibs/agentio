use authbox::pki::{sign_ed25519_detached, verify_ed25519_signature};
use peerbus::{EndpointId, SecretKey};
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::error::{Error, Result};
use crate::naming::normalize_topic;

/// Current signed directory wire version.
pub const DIRECTORY_PROTOCOL_VERSION: u16 = 2;
/// Default lifetime of a hosted directory record.
pub const DEFAULT_LEASE_DURATION: Duration = Duration::from_secs(30);
/// Maximum encoded bytes of a record's metadata pairs.
pub const MAX_RECORD_META_BYTES: usize = 4096;
/// Maximum encoded bytes of a record's dial address.
pub const MAX_RECORD_ADDR_BYTES: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum DirectoryOperation {
    Announce,
    Withdraw,
}

/// The peerbus exchange family hosted at a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ExchangeKind {
    /// Publish/subscribe stream.
    PubSub,
    /// Request/response call.
    ReqRes,
    /// Query/answer stream.
    QueAns,
    /// Upload/acknowledgement stream.
    PutAck,
    /// Bidirectional pipe.
    Pip,
    /// Liveness record of one agent, hosted under the reserved prefix.
    Presence,
}

impl ExchangeKind {
    /// Short lowercase name, as the CLI and bindings print it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PubSub => "pubsub",
            Self::ReqRes => "reqres",
            Self::QueAns => "queans",
            Self::PutAck => "putack",
            Self::Pip => "pip",
            Self::Presence => "presence",
        }
    }
}

/// Delivery policy a host advertises, mirroring [`peerbus::DeliveryPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Delivery {
    /// Every message while transport limits allow it.
    Reliable,
    /// Slow receivers may skip older samples.
    Latest,
    /// Loss is acceptable.
    BestEffort,
}

/// Transport QoS a host advertises with its record, mirroring [`peerbus::TopicQos`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RecordQos {
    /// Delivery policy.
    pub delivery: Delivery,
    /// Largest message the host accepts or sends.
    pub max_message_bytes: u64,
    /// In-flight byte budget.
    pub max_inflight_bytes: u64,
    /// Chunk size for large messages.
    pub chunk_bytes: u64,
    /// Subscriber queue depth.
    pub subscriber_queue: u64,
    /// Scheduling priority.
    pub priority: u8,
}

impl From<peerbus::TopicQos> for RecordQos {
    fn from(qos: peerbus::TopicQos) -> Self {
        let wide = |value: usize| u64::try_from(value).unwrap_or(u64::MAX);
        Self {
            delivery: match qos.delivery {
                peerbus::DeliveryPolicy::Reliable => Delivery::Reliable,
                peerbus::DeliveryPolicy::Latest => Delivery::Latest,
                peerbus::DeliveryPolicy::BestEffort => Delivery::BestEffort,
            },
            max_message_bytes: wide(qos.max_message_bytes),
            max_inflight_bytes: wide(qos.max_inflight_bytes),
            chunk_bytes: wide(qos.chunk_bytes),
            subscriber_queue: wide(qos.subscriber_queue),
            priority: qos.priority,
        }
    }
}

impl From<RecordQos> for peerbus::TopicQos {
    fn from(qos: RecordQos) -> Self {
        let narrow = |value: u64| usize::try_from(value).unwrap_or(usize::MAX);
        Self {
            delivery: match qos.delivery {
                Delivery::Reliable => peerbus::DeliveryPolicy::Reliable,
                Delivery::Latest => peerbus::DeliveryPolicy::Latest,
                Delivery::BestEffort => peerbus::DeliveryPolicy::BestEffort,
            },
            max_message_bytes: narrow(qos.max_message_bytes),
            max_inflight_bytes: narrow(qos.max_inflight_bytes),
            chunk_bytes: narrow(qos.chunk_bytes),
            subscriber_queue: narrow(qos.subscriber_queue),
            priority: qos.priority,
        }
    }
}

/// Input used to create and sign a current directory record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicRecordSpec {
    topic: String,
    exchange: ExchangeKind,
    request_type_hash: u64,
    response_type_hash: Option<u64>,
    revision: u64,
    lease_expires_at_ms: u64,
    machine_name: Option<String>,
    instance: u64,
    addr: Option<Vec<u8>>,
    qos: Option<RecordQos>,
    meta: Vec<(String, String)>,
}

impl TopicRecordSpec {
    /// Create unsigned record input using the default lease duration.
    pub fn new(
        topic: impl Into<String>,
        exchange: ExchangeKind,
        request_type_hash: u64,
        response_type_hash: Option<u64>,
        revision: u64,
        machine_name: Option<impl Into<String>>,
    ) -> Self {
        Self {
            topic: topic.into(),
            exchange,
            request_type_hash,
            response_type_hash,
            revision,
            lease_expires_at_ms: default_lease_deadline_ms(),
            machine_name: machine_name.map(Into::into),
            instance: 0,
            addr: None,
            qos: None,
            meta: Vec::new(),
        }
    }

    /// Override the absolute Unix-millisecond lease deadline.
    pub fn lease_expires_at_ms(mut self, lease_expires_at_ms: u64) -> Self {
        self.lease_expires_at_ms = lease_expires_at_ms;
        self
    }

    /// Tag the record with the owner's per-start instance nonce.
    pub fn instance(mut self, instance: u64) -> Self {
        self.instance = instance;
        self
    }

    /// Carry the owner's dial address, so callers can reach it without discovery.
    pub fn addr(mut self, addr: &peerbus::EndpointAddr) -> Self {
        self.addr = postcard::to_allocvec(addr).ok();
        self
    }

    /// Advertise the host's transport QoS.
    pub fn qos(mut self, qos: impl Into<RecordQos>) -> Self {
        self.qos = Some(qos.into());
        self
    }

    /// Attach descriptive key/value metadata.
    pub fn meta(mut self, meta: impl IntoIterator<Item = (String, String)>) -> Self {
        self.meta = meta.into_iter().collect();
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TopicRecordBody {
    protocol_version: u16,
    operation: DirectoryOperation,
    topic: String,
    exchange: ExchangeKind,
    request_type_hash: u64,
    response_type_hash: Option<u64>,
    owner: [u8; 32],
    revision: u64,
    lease_expires_at_ms: u64,
    machine_name: Option<String>,
    instance: u64,
    addr: Option<Vec<u8>>,
    qos: Option<RecordQos>,
    meta: Vec<(String, String)>,
}

impl TopicRecordBody {
    /// Check the bounded optional fields against the owner.
    fn check_bounds(&self) -> Result<()> {
        let invalid = |reason: String| Error::InvalidRecord {
            topic: self.topic.clone(),
            reason,
        };
        let meta_bytes: usize = self.meta.iter().map(|(k, v)| k.len() + v.len()).sum();
        if meta_bytes > MAX_RECORD_META_BYTES {
            return Err(invalid(format!(
                "metadata is {meta_bytes} bytes; maximum is {MAX_RECORD_META_BYTES}"
            )));
        }
        if let Some(addr) = &self.addr {
            if addr.len() > MAX_RECORD_ADDR_BYTES {
                return Err(invalid(format!(
                    "dial address is {} bytes; maximum is {MAX_RECORD_ADDR_BYTES}",
                    addr.len()
                )));
            }
            let decoded: peerbus::EndpointAddr = postcard::from_bytes(addr)
                .map_err(|error| invalid(format!("dial address does not decode: {error}")))?;
            if decoded.id.as_bytes() != &self.owner {
                return Err(invalid("dial address names another endpoint".to_string()));
            }
        }
        Ok(())
    }
}

/// An owner-signed, leased topic record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicEntry {
    body: TopicRecordBody,
    signature: Vec<u8>,
}

impl TopicEntry {
    /// Create an owner-signed topic entry from normalized record input.
    pub fn signed(spec: TopicRecordSpec, secret: &SecretKey) -> Result<Self> {
        let normalized = normalize_topic(&spec.topic)?;
        if normalized != spec.topic {
            return Err(Error::InvalidTopic {
                topic: spec.topic,
                reason: "directory records require a normalized absolute topic".to_string(),
            });
        }
        let body = TopicRecordBody {
            protocol_version: DIRECTORY_PROTOCOL_VERSION,
            operation: DirectoryOperation::Announce,
            topic: normalized,
            exchange: spec.exchange,
            request_type_hash: spec.request_type_hash,
            response_type_hash: spec.response_type_hash,
            owner: *secret.public().as_bytes(),
            revision: spec.revision,
            lease_expires_at_ms: spec.lease_expires_at_ms,
            machine_name: spec.machine_name,
            instance: spec.instance,
            addr: spec.addr,
            qos: spec.qos,
            meta: spec.meta,
        };
        body.check_bounds()?;
        let signature = sign_ed25519_detached(&postcard::to_allocvec(&body)?, &secret.to_bytes())
            .map_err(|error| Error::ControlPlane(error.to_string()))?;
        Ok(Self { body, signature })
    }

    /// Verify protocol version, lease validity, and owner signature.
    pub fn verify(&self, now_ms: u64) -> Result<()> {
        if self.body.protocol_version != DIRECTORY_PROTOCOL_VERSION {
            return Err(Error::UnsupportedProtocol(self.body.protocol_version));
        }
        if self.body.operation != DirectoryOperation::Announce {
            return Err(Error::InvalidDirectoryOperation {
                topic: self.body.topic.clone(),
            });
        }
        if normalize_topic(&self.body.topic)? != self.body.topic {
            return Err(Error::InvalidTopic {
                topic: self.body.topic.clone(),
                reason: "directory records require a normalized absolute topic".to_string(),
            });
        }
        if self.body.lease_expires_at_ms <= now_ms {
            return Err(Error::ExpiredRecord {
                topic: self.body.topic.clone(),
            });
        }
        let valid = verify_ed25519_signature(
            &postcard::to_allocvec(&self.body)?,
            &self.signature,
            &self.body.owner,
        )
        .map_err(|error| Error::ControlPlane(error.to_string()))?;
        if !valid {
            return Err(Error::InvalidSignature {
                topic: self.body.topic.clone(),
            });
        }
        self.body.check_bounds()
    }

    /// Whether `other` carries the same owner content, ignoring revision,
    /// lease, signature and dial address.
    pub fn same_content(&self, other: &TopicEntry) -> bool {
        let strip = |body: &TopicRecordBody| {
            let mut body = body.clone();
            body.revision = 0;
            body.lease_expires_at_ms = 0;
            body.addr = None;
            body
        };
        strip(&self.body) == strip(&other.body)
    }

    /// Verify an exchange family and its request and response wire hashes.
    pub fn validate_exchange(
        &self,
        exchange: ExchangeKind,
        request_type_hash: u64,
        response_type_hash: Option<u64>,
    ) -> Result<()> {
        if self.body.exchange != exchange {
            return Err(Error::ExchangeMismatch {
                topic: self.body.topic.clone(),
                expected: exchange,
                actual: self.body.exchange,
            });
        }
        // A record adopted from a raw peerbus topic carries no response
        // type; peerbus still checks it on the wire.
        let response_known = self.body.response_type_hash.is_some();
        if self.body.request_type_hash != request_type_hash
            || (response_known && self.body.response_type_hash != response_type_hash)
        {
            return Err(Error::TypeMismatch {
                topic: self.body.topic.clone(),
            });
        }
        Ok(())
    }

    /// Return the normalized topic.
    pub fn topic(&self) -> &str {
        &self.body.topic
    }

    /// Return the hosted exchange family.
    pub fn exchange(&self) -> ExchangeKind {
        self.body.exchange
    }

    /// Return the request or payload wire-type hash.
    pub fn request_type_hash(&self) -> u64 {
        self.body.request_type_hash
    }

    /// Return the response wire-type hash for bidirectional exchanges.
    pub fn response_type_hash(&self) -> Option<u64> {
        self.body.response_type_hash
    }

    /// Return the signing owner's endpoint identifier.
    pub fn endpoint_id(&self) -> EndpointId {
        EndpointId::from_bytes(&self.body.owner).expect("verified endpoint id bytes")
    }

    /// Return the owner-scoped monotonic revision.
    pub fn revision(&self) -> u64 {
        self.body.revision
    }

    /// Return the absolute Unix-millisecond lease deadline.
    pub fn lease_expires_at_ms(&self) -> u64 {
        self.body.lease_expires_at_ms
    }

    /// Return the optional machine name carried by this record.
    pub fn machine_name(&self) -> Option<&str> {
        self.body.machine_name.as_deref()
    }

    /// Return the owner's per-start instance nonce.
    pub fn instance(&self) -> u64 {
        self.body.instance
    }

    /// Return the owner's signed dial address, if the record carries one.
    pub fn addr(&self) -> Option<peerbus::EndpointAddr> {
        let bytes = self.body.addr.as_deref()?;
        postcard::from_bytes(bytes).ok()
    }

    /// Return the QoS the host advertises, if any.
    pub fn qos(&self) -> Option<RecordQos> {
        self.body.qos
    }

    /// Return the record's metadata pairs.
    pub fn meta(&self) -> &[(String, String)] {
        &self.body.meta
    }

    /// Return one metadata value by key.
    pub fn meta_value(&self, key: &str) -> Option<&str> {
        self.body
            .meta
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    #[cfg(test)]
    pub(crate) fn signature_mut(&mut self) -> &mut Vec<u8> {
        &mut self.signature
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct WithdrawalBody {
    protocol_version: u16,
    operation: DirectoryOperation,
    topic: String,
    exchange: ExchangeKind,
    owner: [u8; 32],
    revision: u64,
    target_revision: u64,
    target_signature: Vec<u8>,
}

/// An owner-signed request to remove a hosted topic record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicWithdrawal {
    body: WithdrawalBody,
    signature: Vec<u8>,
}

impl TopicWithdrawal {
    /// Sign a withdrawal bound to one exact current topic entry.
    pub fn signed(entry: &TopicEntry, revision: u64, secret: &SecretKey) -> Result<Self> {
        if secret.public() != entry.endpoint_id() {
            return Err(Error::OwnershipConflict {
                topic: entry.topic().to_string(),
            });
        }
        let body = WithdrawalBody {
            protocol_version: DIRECTORY_PROTOCOL_VERSION,
            operation: DirectoryOperation::Withdraw,
            topic: entry.topic().to_string(),
            exchange: entry.exchange(),
            owner: *secret.public().as_bytes(),
            revision,
            target_revision: entry.revision(),
            target_signature: entry.signature.clone(),
        };
        let signature = sign_ed25519_detached(&postcard::to_allocvec(&body)?, &secret.to_bytes())
            .map_err(|error| Error::ControlPlane(error.to_string()))?;
        Ok(Self { body, signature })
    }

    /// Verify the withdrawal protocol version and owner signature.
    pub fn verify(&self) -> Result<()> {
        if self.body.protocol_version != DIRECTORY_PROTOCOL_VERSION {
            return Err(Error::UnsupportedProtocol(self.body.protocol_version));
        }
        if self.body.operation != DirectoryOperation::Withdraw {
            return Err(Error::InvalidDirectoryOperation {
                topic: self.body.topic.clone(),
            });
        }
        if normalize_topic(&self.body.topic)? != self.body.topic {
            return Err(Error::InvalidTopic {
                topic: self.body.topic.clone(),
                reason: "directory withdrawals require a normalized absolute topic".to_string(),
            });
        }
        let valid = verify_ed25519_signature(
            &postcard::to_allocvec(&self.body)?,
            &self.signature,
            &self.body.owner,
        )
        .map_err(|error| Error::ControlPlane(error.to_string()))?;
        if !valid {
            return Err(Error::InvalidSignature {
                topic: self.body.topic.clone(),
            });
        }
        Ok(())
    }

    /// Return the normalized topic to withdraw.
    pub fn topic(&self) -> &str {
        &self.body.topic
    }

    /// Return the exchange family to withdraw.
    pub fn exchange(&self) -> ExchangeKind {
        self.body.exchange
    }

    /// Return the signing owner's endpoint identifier.
    pub fn endpoint_id(&self) -> EndpointId {
        EndpointId::from_bytes(&self.body.owner).expect("verified endpoint id bytes")
    }

    /// Return the withdrawal revision.
    pub fn revision(&self) -> u64 {
        self.body.revision
    }

    pub(crate) fn targets(&self, entry: &TopicEntry) -> bool {
        self.body.target_revision == entry.revision()
            && self.body.target_signature == entry.signature
    }
}

/// Return the current Unix time in milliseconds.
pub fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

/// Return a default lease deadline relative to the current time.
pub fn default_lease_deadline_ms() -> u64 {
    unix_time_ms().saturating_add(
        DEFAULT_LEASE_DURATION
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX),
    )
}

pub(crate) fn next_revision_seed() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .try_into()
        .unwrap_or(u64::MAX.saturating_sub(1_000_000))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(secret: &SecretKey) -> TopicEntry {
        TopicEntry::signed(
            TopicRecordSpec::new(
                "/signed/topic",
                ExchangeKind::ReqRes,
                10,
                Some(20),
                1,
                Some("owner"),
            ),
            secret,
        )
        .unwrap()
    }

    #[test]
    fn signed_record_verifies() {
        record(&SecretKey::generate())
            .verify(unix_time_ms())
            .unwrap();
    }

    #[test]
    fn mutations_invalidate_signature() {
        let mut cases = Vec::new();

        let mut topic = record(&SecretKey::generate());
        topic.body.topic.push_str("/changed");
        cases.push(topic);

        let mut owner = record(&SecretKey::generate());
        owner.body.owner = *SecretKey::generate().public().as_bytes();
        cases.push(owner);

        let mut request_hash = record(&SecretKey::generate());
        request_hash.body.request_type_hash ^= 1;
        cases.push(request_hash);

        let mut response_hash = record(&SecretKey::generate());
        response_hash.body.response_type_hash = Some(21);
        cases.push(response_hash);

        let mut expiry = record(&SecretKey::generate());
        expiry.body.lease_expires_at_ms += 1;
        cases.push(expiry);

        let mut signature = record(&SecretKey::generate());
        signature.signature[0] ^= 1;
        cases.push(signature);

        for case in cases {
            assert!(matches!(
                case.verify(unix_time_ms()),
                Err(Error::InvalidSignature { .. })
            ));
        }
    }

    #[test]
    fn expired_record_is_rejected() {
        let secret = SecretKey::generate();
        let expired = TopicEntry::signed(
            TopicRecordSpec::new(
                "/expired",
                ExchangeKind::PubSub,
                10,
                None,
                1,
                None::<String>,
            )
            .lease_expires_at_ms(unix_time_ms().saturating_sub(1)),
            &secret,
        )
        .unwrap();
        assert!(matches!(
            expired.verify(unix_time_ms()),
            Err(Error::ExpiredRecord { .. })
        ));
    }

    #[test]
    fn exchange_and_type_mismatches_are_typed() {
        let record = record(&SecretKey::generate());
        assert!(matches!(
            record.validate_exchange(ExchangeKind::PubSub, 10, Some(20)),
            Err(Error::ExchangeMismatch { .. })
        ));
        assert!(matches!(
            record.validate_exchange(ExchangeKind::ReqRes, 11, Some(20)),
            Err(Error::TypeMismatch { .. })
        ));
        assert!(matches!(
            record.validate_exchange(ExchangeKind::ReqRes, 10, Some(21)),
            Err(Error::TypeMismatch { .. })
        ));
    }

    #[test]
    fn another_owner_cannot_sign_withdrawal() {
        let owner = SecretKey::generate();
        let record = record(&owner);
        let result = TopicWithdrawal::signed(&record, 2, &SecretKey::generate());
        assert!(matches!(result, Err(Error::OwnershipConflict { .. })));
    }

    #[test]
    fn signed_records_require_normalized_topics() {
        let result = TopicEntry::signed(
            TopicRecordSpec::new(
                "relative/topic",
                ExchangeKind::PubSub,
                1,
                None,
                1,
                None::<String>,
            ),
            &SecretKey::generate(),
        );
        assert!(matches!(result, Err(Error::InvalidTopic { .. })));
    }

    #[test]
    fn verification_enforces_topic_and_operation_semantics() {
        let secret = SecretKey::generate();
        let mut non_normalized = record(&secret);
        non_normalized.body.topic = "relative/topic".to_string();
        non_normalized.signature = sign_ed25519_detached(
            &postcard::to_allocvec(&non_normalized.body).unwrap(),
            &secret.to_bytes(),
        )
        .unwrap();
        assert!(matches!(
            non_normalized.verify(unix_time_ms()),
            Err(Error::InvalidTopic { .. })
        ));

        let current = record(&secret);
        let mut wrong_record_operation = current.clone();
        wrong_record_operation.body.operation = DirectoryOperation::Withdraw;
        wrong_record_operation.signature = sign_ed25519_detached(
            &postcard::to_allocvec(&wrong_record_operation.body).unwrap(),
            &secret.to_bytes(),
        )
        .unwrap();
        assert!(matches!(
            wrong_record_operation.verify(unix_time_ms()),
            Err(Error::InvalidDirectoryOperation { .. })
        ));

        let mut withdrawal = TopicWithdrawal::signed(&current, 2, &secret).unwrap();
        withdrawal.body.operation = DirectoryOperation::Announce;
        withdrawal.signature = sign_ed25519_detached(
            &postcard::to_allocvec(&withdrawal.body).unwrap(),
            &secret.to_bytes(),
        )
        .unwrap();
        assert!(matches!(
            withdrawal.verify(),
            Err(Error::InvalidDirectoryOperation { .. })
        ));
    }

    #[test]
    fn dial_address_round_trips_and_must_name_the_owner() {
        let secret = SecretKey::generate();
        let own = peerbus::EndpointAddr::new(secret.public());
        let spec =
            || TopicRecordSpec::new("/addr", ExchangeKind::PubSub, 1, None, 1, None::<String>);
        let record = TopicEntry::signed(spec().addr(&own), &secret).unwrap();
        record.verify(unix_time_ms()).unwrap();
        assert_eq!(record.addr().unwrap().id, secret.public());

        let foreign = peerbus::EndpointAddr::new(SecretKey::generate().public());
        let result = TopicEntry::signed(spec().addr(&foreign), &secret);
        assert!(matches!(result, Err(Error::InvalidRecord { .. })));
    }

    #[test]
    fn metadata_is_bounded() {
        let big = vec![("k".to_string(), "v".repeat(MAX_RECORD_META_BYTES))];
        let result = TopicEntry::signed(
            TopicRecordSpec::new("/meta", ExchangeKind::PubSub, 1, None, 1, None::<String>)
                .meta(big),
            &SecretKey::generate(),
        );
        assert!(matches!(result, Err(Error::InvalidRecord { .. })));
    }

    #[test]
    fn same_content_ignores_renewal_fields_only() {
        let secret = SecretKey::generate();
        let spec = |revision, instance| {
            TopicRecordSpec::new("/same", ExchangeKind::PubSub, 1, None, revision, Some("m"))
                .instance(instance)
                .qos(peerbus::TopicQos::latest())
        };
        let first = TopicEntry::signed(spec(1, 7), &secret).unwrap();
        let renewed = TopicEntry::signed(
            spec(2, 7).addr(&peerbus::EndpointAddr::new(secret.public())),
            &secret,
        )
        .unwrap();
        let restarted = TopicEntry::signed(spec(3, 8), &secret).unwrap();
        assert!(first.same_content(&renewed));
        assert!(!first.same_content(&restarted));
        assert_eq!(
            peerbus::TopicQos::from(first.qos().unwrap()).delivery,
            peerbus::DeliveryPolicy::Latest
        );
    }

    #[test]
    fn withdrawal_signature_is_domain_separated() {
        let secret = SecretKey::generate();
        let record = record(&secret);
        let withdrawal = TopicWithdrawal::signed(&record, 2, &secret).unwrap();
        assert_eq!(record.body.operation, DirectoryOperation::Announce);
        assert_eq!(withdrawal.body.operation, DirectoryOperation::Withdraw);
        assert_ne!(
            postcard::to_allocvec(&record.body).unwrap(),
            postcard::to_allocvec(&withdrawal.body).unwrap()
        );
    }
}
