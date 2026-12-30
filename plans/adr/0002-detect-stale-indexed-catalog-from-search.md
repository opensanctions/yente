# 2. Detect a stale Indexed Catalog from the indexes a search reports

Status: accepted

## Context

Several yente instances can share a search backend, and usually only one process reindexes. The others cache an Indexed Catalog and aren't told when an index joins or leaves the alias. Listing the alias on every request costs a round trip per request.

A dataset can be empty and only get entities later. Until then, it should still be searchable and listed in `searched`, so empty indexes are supported.

## Decision

The candidate search aggregates on `_index`. If it reports an index the cached Indexed Catalog doesn't describe, the catalog is rebuilt and the search repeated once. If the repeated search reports one too, the request gets a 503.

The catalog is also rebuilt:

- when the available catalog is refreshed.
- when a query names a dataset the catalog doesn't have, or a manifest `datasets` collection whose datasets it doesn't all have yet, and the indexes behind the alias have changed since the catalog was built. The query is then resolved against the rebuilt catalog, and searched if it's valid. A query naming a missing dataset doesn't search, so no search would report the new index.

## Consequences

- No extra request in the common case, and one repeated search per instance per reindex. A query naming a missing dataset costs one alias listing.
- The search doesn't report empty indexes, so an index missing from the report may be empty rather than removed, and doesn't make the catalog stale. Since empty indexes are supported, a removed index is tolerated in the catalog, and in `searched`, until the next rebuild. Results aren't affected.
- If an empty index replaces an index already in the cached catalog, the search doesn't report the replacement. `searched` can therefore show the previous version of the scope until the indexed catalog is rebuilt.
