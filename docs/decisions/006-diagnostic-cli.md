# Diagnostic CLI

## Context

Decision 005 kept agentio library-only and required a separate decision
before any binary ships. Since then a composition has gained presence
records, watchable directories, prefix subscriptions and bags, and the only
way to look at a live composition was to write Rust against the library.
Gearbox carries its own CLI for its own topics; every other consumer would
need the same.

## Decision

Agentio ships one diagnostic binary, `agentio`, behind the `cli` cargo
feature. It is built only from the library's public API and adds no
dependencies; arguments are parsed by hand.

Commands: `agents`, `did`, `peers`, `topics`, `watch`, `echo`, `hz`,
`call`, `record`, `play`, `health`.

- The binary joins a composition as an ordinary agent with a persisted
  identity, `agentio-cli` unless `--identity` names another. `agentio did`
  prints its `did:key`. Seeds must allow that identity; the binary never
  widens any agent's allowlist and never asks for `allow_any_peer`.
- Seeds are given by builder name or `did:key`. With no `--seed`, every
  live agent in the host rendezvous directory is a seed.
- It hosts no presence record and writes no rendezvous record, so looking
  at a composition does not change what other agents list.
- `echo`, `hz`, `call`, `record` and `play` work on topics whose wire type
  is `DatapodMsg` or `RawMsg`, the type-erased envelopes. Other typed topics
  are listed but not decoded; recording them needs the typed
  `agentio::bag::Recorder` in the program that knows the type.

## Consequences

`cargo build --features cli` produces the binary. CI builds and lints it
through the all-features targets. No release artifact is published:
decision 005's source-only release product still holds, and packaging the
binary needs its own decision.

## Rejected alternatives

- `clap` was rejected to keep the dependency graph unchanged for library
  users; the feature gate would hide it, but the lockfile and audit surface
  would still grow.
- Decoding arbitrary typed topics was rejected: the binary cannot know
  types it was not compiled with, and peerbus subscriptions are typed by
  their wire hash.
- Making seeds allow the CLI automatically was rejected for the same reason
  decision 002 keeps bootstrap and authorization apart.
