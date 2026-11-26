//! `agentio` — Agent IO interface and agent composition crate built on top of `peerbus`.
//!
//! `agentio` provides identity management (`did:key`), directory tracking, topic referral resolution,
//! topic namespacing, and an ergonomic `Agent` API for agent composition across machines.

#![warn(missing_docs)]

/// Agent construction, lifecycle, and typed exchange APIs.
pub mod agent;
/// Async wrappers over the blocking API, behind the `async` feature.
#[cfg(feature = "async")]
pub mod aio;
/// Record and replay topics through bag files.
pub mod bag;
/// Authenticated directory records, storage, health, and wire protocol.
pub mod directory;
/// Values carried in `DatapodMsg` envelopes.
pub mod envelope;
/// Error and result types.
pub mod error;
/// Direct endpoint-addressed escape hatches.
pub mod escape;
/// C ABI over `RawMsg` topics, behind the `ffi` feature.
#[cfg(feature = "ffi")]
pub mod ffi;
/// Identity loading, persistence, and DID helpers.
pub mod identity;
/// Topic normalization and machine-name mappings.
pub mod naming;
/// Python bindings (pyo3), behind the `python` feature.
#[cfg(feature = "python")]
pub mod python;
/// Host-local rendezvous records of live agents.
pub mod rendezvous;

pub use agent::{
    Agent, AgentBuilder, ClientOptions, DirectoryMode, Follow, HostOptions, HostedGuard,
    MIN_LOCAL_PRODUCERS, Pod, PrefixSubscriber, Registered, ServeQueries, ServeRequests,
    ServeUploads, Service, Trust, TryIntoBootstrapPeer, decode,
};
pub use authbox;
pub use authbox::did;
pub use directory::{
    Delivery, Directory, DirectoryEvent, DirectoryHealth, DirectoryWatch, ExchangeKind,
    PRESENCE_PREFIX, PeerInfo, RESOLUTION_TOPIC, RecordQos, ResolveRequest, ResolveResponse,
    TopicEntry, TopicRecordSpec, TopicWithdrawal, presence_topic,
};
pub use envelope::{
    AnswerPacked, CallPacked, Message, QueryPacked, RecvPacked, SendPacked, ServePacked, Unpack,
    pack, unpack,
};
pub use error::{Error, Result};
pub use escape::ById;
pub use identity::{
    IdentitySource, default_keys_dir, did_key, load_or_generate_key, resolve_identity, save_did_key,
};
pub use naming::{
    Machine, NameTable, RESERVED_PREFIX, is_reserved, normalize_topic, qualify_participant_topic,
    topic_under,
};
pub use peerbus::{DatapodMsg, DeliveryPolicy, LocalConfig, TopicQos};
pub use rendezvous::{LocalAgent, find_local, find_local_did, local_agents, rendezvous_dir};
