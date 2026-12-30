# 4. Resolve dataset queries against scope snapshots recorded at index time

Status: accepted

## Context

A dataset query, and the `searched` report, should match what the searched indexes contain. The available catalog doesn't say what that is: it changes after an index is built, e.g. a dataset added to a scope or a new version, and yente instances sharing a search backend can have different manifests.

## Decision

Each entity index records a snapshot of the scope it was built from, before it joins the alias. Dataset queries are resolved against the snapshots of the indexes behind the alias, not the available catalog. [ADR 0001](0001-store-scope-snapshots-in-index-meta.md) records where snapshots are stored.

## Consequences

- A dataset can be queried once it's indexed, and not before. `searched` gives the version each scope was indexed at.
- Every index a search can reach has a snapshot. An index without one, e.g. one built by an older yente, fails queries with a 503 until it's rebuilt, and an upgrade bumps `INDEX_VERSION` so every scope is reindexed with a snapshot.
- Snapshots only keep the dataset fields query resolution needs, so auth tokens and other secrets in the manifest aren't stored.
