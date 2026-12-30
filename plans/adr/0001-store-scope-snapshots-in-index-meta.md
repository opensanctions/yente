# 1. Store scope snapshots in the entity index's `_meta`

Status: accepted

## Context

Each entity index needs a record of the scope it was built from, readable by every yente instance sharing the search backend. The alternative is a document per entity index in a separate `{INDEX_NAME}-scope-snapshots` index.

`_meta` is stored in the mapping, which is part of the cluster state. The `default` snapshot is 1.6 MB of JSON (350 KB gzipped) for 523 datasets. Elasticsearch stores mappings compressed. Half the size is `resources`, which query resolution doesn't need.

## Decision

Store each index's snapshot in its own `_meta`, leaving out fields query resolution doesn't use.

## Consequences

- A snapshot is created and deleted with its index. The snapshot index, orphan cleanup and its permissions go away.
- One `_mapping` request reads the snapshots of every index behind the alias.
- Readers of other `_meta` keys must filter the response with `filter_path` so they don't fetch the snapshot. The `last_export` metric reads every aliased index's mapping each minute, in every instance.
- With only the fields query resolution uses, the `default` snapshot is 107 KB of JSON (22 KB gzipped).
