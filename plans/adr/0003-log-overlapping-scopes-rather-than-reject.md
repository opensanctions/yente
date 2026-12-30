# 3. Log overlapping scopes rather than reject the manifest

Status: accepted

## Context

A dataset indexed in more than one scope makes the index serving it ambiguous, so loaded scopes should be disjoint. The collections of a remote catalog change without the deployer changing the manifest, though. In the OpenSanctions catalog, between December 2024 and December 2026:

- `us_sanctions` was nested into `sanctions`, while some of its datasets were in `crime`, `regulatory` and `debarment`.
- `us_ddtc_debarred` was added to `us_sanctions` while in `crime`.
- `pk_proscribed_persons` moved from `wanted` to `sanctions` in one change.

Rejecting a manifest whose scopes overlap, or that moves a dataset to another scope while it's indexed, would have stopped index updates in every yente loading those collections, including ones whose collections were disjoint when they were deployed. A restart would then fail.

## Decision

Overlapping loaded scopes, and a dataset in more than one index, are logged as warnings. The manifest is accepted, and indexes are updated as usual. A dataset in more than one index is searched in each of them.

## Consequences

- Updates continue whatever the remote catalog does to its collections.
- A dataset moving to another loaded scope is in both indexes until the old scope's index is rebuilt.
- While a dataset is in more than one index, its entities can be returned twice, with an arbitrary version picked and returned as a match.
