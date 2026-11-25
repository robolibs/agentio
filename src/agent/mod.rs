/// Agent builder configuration.
pub mod builder;
/// Directory control loop: announce, withdraw, reconcile, query, renew.
mod control;
/// Main Agent API and lifecycle.
pub mod core;
/// Typed hosted handles and resolved clients for every exchange family.
mod exchange;
/// Directory topology and peer conversion types.
pub mod mode;
/// Hosted handles with directory lifecycle management.
pub mod registered;
/// Resolver service answering directory control requests.
mod resolver;

pub use builder::AgentBuilder;
pub use core::Agent;
pub use exchange::Pod;
pub use mode::{DirectoryMode, TryIntoBootstrapPeer};
pub use registered::{HostedGuard, Registered};
