# Access Rules and Standby Hosting

## Context

Decision 002 made inbound access deny-by-default with an allowlist that could
only grow. A compromised or retired peer could not be cut off without
restarting the agent, and every allowed peer could open every hosted topic.
Decision 004 allows one live owner per topic, which left no way to keep a warm
replacement for a service.

## Decision

Peerbus (revision `5ec9d88`) provides `disallow_peer`, which adds a peer to a
deny set that overrides both the allowlist and `allow_any_peer`, closes the
peer's live inbound connections, and is re-checked on every accepted stream.
It also provides per-topic rules checked in every exchange family's stream
handler right after the handshake. Agentio exposes them as:

- `Agent::revoke_peer`, which also drops the peer from `allowed_peers()`;
- `Agent::restrict_topic`, `unrestrict_topic` and `topic_allows`;
- `HostOptions::allow_only`, which sets a rule when a handle is hosted and
  lifts it when the handle is dropped.

The rules apply to QUIC. Same-host shared memory is not authenticated by
peerbus, so a co-located peer is governed by operating-system permissions
unless agents use `skip_shm()`.

Standby hosting keeps decision 004's single live owner. A handle hosted with
`HostOptions::standby()` while another owner's live record exists opens its
peerbus handle immediately but registers no record. The control loop claims
the topic as soon as no live owner record remains in the agent's local
directory, signs a record and announces it. Withdrawal and lease expiry are
the only triggers, so a standby never displaces a live owner.

## Consequences

Operators can cut off a peer at runtime and narrow sensitive topics to named
peers. A failed or withdrawn service owner is replaced within one lease by a
standby that its clients reach through `Follow` handles. A standby only learns
of withdrawals through its own directory, so failover after a crash takes up
to one lease plus a reconciliation interval.

## Rejected alternatives

- Several live owners per topic were rejected: they change every conflict rule
  of decision 004, and fan-in across publishers is already served by prefix
  subscriptions over per-owner topics.
- Topic rules enforced only in agentio's directory were rejected: hiding a
  record does not stop a peer that knows the owner's id from dialing it.
- Promoting a standby by election was rejected as a new coordination protocol;
  leases already bound how long a dead owner holds a topic.
