/// Agent builder configuration.
pub mod builder;
/// Directory control loop: announce, withdraw, reconcile, query, renew.
mod control;
/// Main Agent API and lifecycle.
pub mod core;
/// Builder configuration from environment variables.
mod env;
/// Typed hosted handles and resolved clients for every exchange family.
mod exchange;
/// Client handles that follow a topic's owner across changes.
mod follow;
/// Directory topology and peer conversion types.
pub mod mode;
/// Client and host options: QoS, metadata, waiting.
mod options;
/// Merged subscriptions over every topic under a prefix.
mod prefix;
/// Hosted handles with directory lifecycle management.
pub mod registered;
/// Resolver service answering directory control requests.
mod resolver;
/// Closure-driven serving, service threads and one-shot calls.
mod serve;
/// Trusted peers shared by several agents of one process.
mod trust;

pub use builder::{AgentBuilder, MIN_LOCAL_PRODUCERS};
pub use core::Agent;
pub use exchange::Pod;
pub use follow::Follow;
pub use mode::{DirectoryMode, TryIntoBootstrapPeer};
pub use options::{ClientOptions, HostOptions};
pub use prefix::PrefixSubscriber;
pub use registered::{HostedGuard, Registered};
pub(crate) use serve::SERVICE_POLL;
pub use serve::{ServeQueries, ServeRequests, ServeUploads, Service, decode};
pub use trust::Trust;
