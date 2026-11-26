use peerbus::EndpointId;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use crate::error::Result;

use super::core::{Agent, AgentInner};
use super::mode::TryIntoBootstrapPeer;

#[derive(Default)]
struct TrustState {
    peers: Vec<EndpointId>,
    members: Vec<Weak<AgentInner>>,
}

impl TrustState {
    /// The live members; dropped agents are forgotten.
    fn live(&mut self) -> Vec<Agent> {
        self.members.retain(|member| member.strong_count() > 0);
        self.members
            .iter()
            .filter_map(Weak::upgrade)
            .map(|inner| Agent { inner })
            .collect()
    }
}

/// A set of trusted peers shared by several agents of one process.
/// Allowing or revoking a peer on the set applies it to every live member
/// at once, and an agent that joins later starts with the whole set. Clones
/// share one set; members are held weakly, so the set never keeps an agent
/// alive.
#[derive(Clone, Default)]
pub struct Trust {
    state: Arc<Mutex<TrustState>>,
}

impl Trust {
    /// An empty set with no members.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, TrustState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Trust `peer` on every member, now and for agents that join later.
    pub fn allow(&self, peer: impl TryIntoBootstrapPeer) -> Result<EndpointId> {
        let peer = peer.try_into_bootstrap_peer()?;
        let _members = {
            let mut state = self.lock();
            if !state.peers.contains(&peer) {
                state.peers.push(peer);
            }
            let members = state.live();
            for member in &members {
                member.allow_peer(peer)?;
            }
            members
        };
        Ok(peer)
    }

    /// Drop `peer` from the set and revoke it on every member (see
    /// [`Agent::revoke_peer`]). Returns whether the set held it.
    pub fn revoke(&self, peer: impl TryIntoBootstrapPeer) -> Result<bool> {
        let peer = peer.try_into_bootstrap_peer()?;
        let (held, _members) = {
            let mut state = self.lock();
            let before = state.peers.len();
            state.peers.retain(|trusted| *trusted != peer);
            let members = state.live();
            for member in &members {
                member.revoke_peer(peer)?;
            }
            (state.peers.len() != before, members)
        };
        Ok(held)
    }

    /// The trusted peers, in the order they were allowed.
    pub fn peers(&self) -> Vec<EndpointId> {
        self.lock().peers.clone()
    }

    /// Whether the set trusts `peer`.
    pub fn contains(&self, peer: &EndpointId) -> bool {
        self.lock().peers.contains(peer)
    }

    /// How many live agents follow the set.
    pub fn members(&self) -> usize {
        let mut state = self.lock();
        state.members.retain(|member| member.strong_count() > 0);
        state.members.len()
    }

    /// Make `agent` a member: it allows every trusted peer now and follows
    /// later changes.
    pub fn join(&self, agent: &Agent) -> Result<()> {
        let mut state = self.lock();
        state.members.retain(|member| member.strong_count() > 0);
        let member = Arc::downgrade(&agent.inner);
        if !state.members.iter().any(|known| known.ptr_eq(&member)) {
            state.members.push(member);
        }
        for peer in &state.peers {
            agent.allow_peer(*peer)?;
        }
        Ok(())
    }

    /// Stop `agent` following the set; what it already allows stays.
    pub fn leave(&self, agent: &Agent) {
        let member = Arc::downgrade(&agent.inner);
        self.lock()
            .members
            .retain(|known| known.strong_count() > 0 && !known.ptr_eq(&member));
    }
}

impl fmt::Debug for Trust {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.lock();
        let live = state
            .members
            .iter()
            .filter(|member| member.strong_count() > 0)
            .count();
        f.debug_struct("Trust")
            .field("peers", &state.peers)
            .field("members", &live)
            .finish()
    }
}
