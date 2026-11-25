# Dependency Model

## Context

Agentio used sibling path dependencies for peerbus and authbox. That worked only
inside one local directory layout and made a clean CI checkout fail before it
could compile. Peerbus also consumed authbox from a different source, which
caused two copies of authbox in the dependency graph.

## Decision

The committed manifest uses immutable git sources on GitHub
(`github.com/robolibs`), the same sources peerbus and gearbox use:

- peerbus by exact revision, bumped intentionally when agentio needs a newer
  API (currently `5ec9d8898d0db7ff034a15376f3aa41b87f36aff`, which adds peer
  revocation and per-topic rules);
- authbox and datapod by release tag (`v0.1.2` and `0.6.2`).

Peerbus release tags lag the APIs agentio uses, so a revision is pinned rather
than a tag. Local sibling overrides are developer configuration and must not be
required by the committed manifest.

The first version of this decision pinned Codeberg sources; the manifest moved
to GitHub with the rest of robolibs.

## Consequences

A standalone checkout can resolve its dependencies. Agentio and peerbus share
the same authbox source. Updating peerbus requires an intentional revision
change, a clean verification run, and the new peerbus revision being published
before agentio's manifest resolves for anyone else.

## Rejected alternatives

- Keeping sibling paths was rejected because CI checks out only agentio.
- Using the peerbus `develop` branch was rejected because it is mutable.
- Using a peerbus release tag was rejected because required APIs are absent.
