# Directory Protocol v2 and Presence

## Context

Version 1 records named an owner only by endpoint id. A client had to find
the owner's address through iroh discovery, which fails or stalls without
relay and DNS access, and made same-host QUIC tests flaky. A restart with a
persisted key produced a record that looked like a plain renewal, so a client
could not tell that its open handle pointed at a dead process. Agents that
hosted no topics were invisible, and nothing told a client which QoS a host
expected.

## Decision

`DIRECTORY_PROTOCOL_VERSION` is 2. A record body additionally signs:

- `instance`: a random nonce drawn once per agent start;
- `addr`: the owner's postcard-encoded `EndpointAddr`, which must name the
  owner and is bounded to `MAX_RECORD_ADDR_BYTES`;
- `qos`: the host's advertised transport QoS, optional;
- `meta`: key/value pairs bounded to `MAX_RECORD_META_BYTES` in total.

Two records of the same owner have the same content when they differ only in
revision, lease, signature and address. The directory reports a change of
content as `DirectoryEvent::Updated` and a pure renewal as nothing, so a
restart is visible and renewals stay quiet. Watches deliver `Added`,
`Updated`, `Withdrawn` and `Expired` events under a prefix, dispatched while
the directory lock is held so a replaying watch neither misses nor repeats a
change.

Every agent hosts one `ExchangeKind::Presence` record at
`/__agentio/agents/<endpoint hex>`, carrying its machine name and metadata
and renewed with its other records. Topics under `/__agentio` cannot be hosted
by callers and are left out of `topics()`.

Dials take the union of every address known for an endpoint: explicit
addresses, the newest signed record and the host-local rendezvous record,
which agents now refresh when their addresses change.

## Consequences

Version 1 peers are rejected as an unsupported protocol; the wire format is
replaced, not run in parallel, as decision 003 set out for unreleased formats.
`peers()` lists every live agent, and a crash is detected one lease after the
last renewal. Follow handles and prefix subscriptions reopen on owner changes
without polling. Records grow by the address, QoS and metadata.

## Rejected alternatives

- Unsigned address hints were rejected: a forged address would redirect
  clients even though the transport would then refuse the impostor's key.
- Reporting renewals as events was rejected because every watcher would wake
  three times per lease for each record.
- A separate presence protocol was rejected; presence reuses the signed,
  leased, reconciled record path.
