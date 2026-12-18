# /v2/match against the indexed scopes

https://github.com/opensanctions/yente/issues/1281

## Decided

- scope snapshots (71e85b2)
  - when an index is built, its scope and every dataset under it are stored as a snapshot in `{INDEX_NAME}-scope-snapshots`
    - the snapshot is written before the index joins the alias, so every index a search can reach has one
    - datasets are stored as FtM datasets, which leaves out yente-only fields like `index_current` and `auth_token`
    - datasets outside the loaded scope aren't included
  - snapshots of deleted indexes are removed during index cleanup
- `/v2/match` resolves dataset queries against what's indexed, not the available catalog (b49da4d, plus the merged catalog)
  - the global catalog is renamed `available_catalog`, and it keeps the `Manifest` it was loaded from
  - queryable:
    - datasets in the snapshots of the indexes behind the alias, including indexes of scopes the manifest no longer loads, until cleanup deletes them
    - collections in the manifest's `datasets` section that aren't loaded themselves, like `full`
  - not queryable (422):
    - datasets only in the available catalog, e.g. a remote `default` when only `sanctions` is loaded. There's no fallback to the live catalog.
  - one catalog of the snapshots, the manifest collections, and the available catalog's loaded scopes with no index yet
  - `INDEX_VERSION` is bumped to `022` so every index is rebuilt with a snapshot. This isn't announced as needing a blue/green deploy, because v2 is beta.
  - `YENTE_DEFAULT_DATASET` must be queryable, otherwise requests without `filters.datasets` get a 422. The default is still `default`. This is documented, with no startup check.
- loaded scopes don't overlap
  - `Catalog.load` rejects a manifest in which a dataset would be indexed in more than one scope: a dataset under two loaded scopes, or a loaded scope inside another
    - a loaded scope has entities to index: `load` set and an entities URL. A catalog's leaves are loaded by default, but without a resource they have nothing to index, as in the firewall docs' offline example.
    - a leaf under two collections within one loaded scope is fine
    - collections the manifest doesn't load, like `full`, don't count
    - two specs giving the same name, across catalogs and the `datasets` section, were already rejected
  - an invalid manifest stops yente from starting. On a later refresh, the previous available catalog is kept and the error logged.
  - a manifest that would index a dataset in another scope than the one the indexed catalog has it in is rejected
    - moving from `sanctions` to `default` takes two deploys: one without `sanctions`, then, once its index and snapshot are gone, one adding `default`. The unavailability in between is planned rather than accidental.
    - the rejection names the dataset, its current scope and index
    - pre-`022` indexes without a snapshot are checked by the scope in their index name
    - checked when the available catalog is refreshed, and again inside the indexing lock against an indexed catalog freshly built from the alias, where a rejected manifest skips the index update. Instances with different manifests can't both pass.
  - a leaf in more than one snapshot, or under a collection that is, is an invariant violation: it's logged when the indexed catalog is built, and a query selecting it gets a 503
- 503 for a dataset the manifest loads but no index contains yet. Only what a query needs counts, so a scope failing to load doesn't affect queries that don't need it.
  - the datasets of a loaded scope with no index yet, e.g. on first startup, after adding a scope, or whose index has no snapshot, however a query selects them
  - a dataset added to an indexed scope since its index was built, only when a query names it. The scope is served as indexed until it's indexed again, so collections, tags and `not` don't select the new dataset. Otherwise every upstream addition to a scope would give tag and `not` queries a 503 until reindexing.
  - before the 503, the indexed catalog is rebuilt if it's older than 5 seconds: the request doesn't search, so it can't find out that the index has joined the alias
- `searched` in the `/v2/match` response, as `{name, version}`, reported from the indexed catalog the search was filtered by
  - each loaded scope in whose index the query selected datasets, with the version it was indexed at. Datasets within a scope aren't listed.
  - each collection from the manifest's `datasets` section that the query names, with the version the manifest gives it, or none. Without one, yente would give it the time it started.
  - an index removed since the catalog was built is still listed until the catalog is rebuilt
- race protection instead of listing the alias on every request
  - the candidate search reports the indexes it ran against, through an `_index` terms aggregation
  - if an index is unknown to the indexed catalog, the catalog is rebuilt and the search repeated. After 2 repeats the request fails with a 503 rather than answer from the wrong catalog.
  - the check is subset only: an index the catalog knows but the search didn't report is accepted
    - empty indexes get no bucket in the aggregation
    - a removed or empty index can't make results wrong. It only leaves the catalog stale until the next catalog refresh or the next new index.
  - the indexed catalog is also rebuilt when the available catalog is refreshed

## Planned, not implemented

- an upstream catalog change that makes loaded scopes overlap, or moves a dataset between loaded scopes, stops catalog refreshes until the manifest changes. Make this visible in metrics; today it's only an error log.
- `/catalog` serving the indexed view (https://github.com/opensanctions/yente/issues/1340)
- validate `YENTE_DEFAULT_DATASET` on startup - removed for now
- empty loads replacing good indexes: today an empty index is rolled into the alias as a success. Options looked at so far:
  - refuse empty rollovers, which needs a policy for datasets that are legitimately empty
  - match the searched indexes exactly, using doc counts

## Not in this branch

- the same entity ID in indexes of disjoint scopes, e.g. a merged `NK-` entity in both the `sanctions` and `peps` collection exports, or a custom dataset reusing a canonical ID
- dropping indexes of scopes no longer loaded before loading new ones: the same-scope rule makes this unnecessary
