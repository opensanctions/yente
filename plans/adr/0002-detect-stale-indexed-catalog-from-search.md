# 2. Detect a stale Indexed Catalog from the indexes a search reports

Status: accepted

## Context

Several yente instances can share a search backend, and usually only one process reindexes. The others cache an Indexed Catalog and aren't told when an index joins or leaves the alias. Listing the alias on every request costs a round trip per request.

## Decision

The candidate search aggregates on `_index`. If it reports an index the cached Indexed Catalog doesn't describe, the catalog is rebuilt and the search repeated, at most twice, then the request gets a 503. The catalog is also rebuilt when the available catalog is refreshed.

## Consequences

- No extra request in the common case, and one repeated search per instance per reindex.
- Empty indexes aren't reported, so an index missing from the report doesn't mean the catalog is stale. A removed index stays in the catalog, and in `searched`, until the next rebuild. Results aren't affected.
