use std::ops::{Deref, DerefMut};
use std::sync::Weak;

use crate::directory::TopicEntry;

use super::control::withdraw_owned_entry;
use super::core::AgentInner;

/// Withdraws a hosted topic's signed directory record when dropped.
pub struct HostedGuard {
    entry: TopicEntry,
    agent: Weak<AgentInner>,
}

impl HostedGuard {
    /// The record this guard withdraws.
    pub fn entry(&self) -> &TopicEntry {
        &self.entry
    }
}

impl Drop for HostedGuard {
    fn drop(&mut self) {
        if let Some(agent) = self.agent.upgrade() {
            withdraw_owned_entry(&agent, &self.entry);
        }
    }
}

/// A hosted peerbus handle that withdraws its signed directory record on drop.
pub struct Registered<H> {
    handle: H,
    guard: HostedGuard,
}

impl<H> Registered<H> {
    pub(crate) fn new(handle: H, entry: TopicEntry, agent: Weak<AgentInner>) -> Self {
        Self {
            handle,
            guard: HostedGuard { entry, agent },
        }
    }

    /// The signed record this handle hosts.
    pub fn entry(&self) -> &TopicEntry {
        &self.guard.entry
    }

    /// Whether this handle's record is live in the directory: false for a
    /// standby still waiting to claim its topic, or once the agent is gone.
    pub fn is_active(&self) -> bool {
        let key = (
            self.guard.entry.topic().to_string(),
            self.guard.entry.exchange(),
        );
        self.guard
            .agent
            .upgrade()
            .is_some_and(|agent| agent.shared.hosted.lock().unwrap().contains_key(&key))
    }

    /// Split the peerbus handle from the record guard, for wrappers that
    /// must own the bare handle; the record stays hosted until the guard
    /// drops.
    pub fn into_parts(self) -> (H, HostedGuard) {
        (self.handle, self.guard)
    }
}

impl<H> Deref for Registered<H> {
    type Target = H;

    fn deref(&self) -> &Self::Target {
        &self.handle
    }
}

impl<H> DerefMut for Registered<H> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.handle
    }
}
