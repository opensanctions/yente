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
    - datasets only in the available catalog, e.g. a remote `default` when only `sanctions` is loaded
    - datasets added since their scope was indexed (planned: 503 instead)
    - datasets of indexes without a snapshot - there's no fallback to the live catalog
  - one catalog of the snapshots and manifest collections
  - `INDEX_VERSION` is bumped to `022` so every index is rebuilt with a snapshot. This isn't announced as needing a blue/green deploy, because v2 is beta.
  - `YENTE_DEFAULT_DATASET` must be queryable, otherwise requests without `filters.datasets` get a 422. The default is still `default`. This is documented, with no startup check.
- loaded scopes don't overlap
  - `Catalog.load` rejects a manifest in which a dataset would be indexed in more than one scope: a dataset under two loaded scopes, or a loaded scope inside another
    - a loaded scope has entities to index: `load` set and an entities URL. A catalog's leaves are loaded by default, but without a resource they have nothing to index, as in the firewall docs' offline example.
    - a leaf under two collections within one loaded scope is fine
    - collections the manifest doesn't load, like `full`, don't count
    - two specs giving the same name, across catalogs and the `datasets` section, were already rejected
  - an invalid manifest stops yente from starting. On a later refresh, the previous available catalog is kept and the error logged.
  - a leaf in more than one snapshot, or under a collection that is, is an invariant violation: it's logged when the indexed catalog is built, and a query selecting it gets a 503
- race protection instead of listing the alias on every request
  - the candidate search reports the indexes it ran against, through an `_index` terms aggregation
  - if an index is unknown to the indexed catalog, the catalog is rebuilt and the search repeated. After 2 repeats the request fails with a 503 rather than answer from the wrong catalog.
  - the check is subset only: an index the catalog knows but the search didn't report is accepted
    - empty indexes get no bucket in the aggregation
    - a removed or empty index can't make results wrong. It only leaves the catalog stale until the next catalog refresh or the next new index.
  - the indexed catalog is also rebuilt when the available catalog is refreshed

## Planned, not implemented

- a dataset is only ever indexed in one scope, so the index serving a dataset is never ambiguous
  - reject a manifest that would load a dataset in a different scope than the indexed catalog has it in
    - moving from `sanctions` to `default` takes two deploys: one without `sanctions`, then, once its index and snapshot are gone, one adding `default`. The unavailability in between is planned rather than accidental.
    - the rejection names the dataset, its current scope and index
    - pre-`022` indexes without a snapshot are checked by the scope in their index name
  - the checks run when the available catalog is refreshed, keeping the previous catalog and failing startup, and inside the indexing lock before indexing, against an indexed catalog freshly built from the alias, so instances with different manifests can't both pass
  - an upstream catalog change that makes loaded scopes overlap stops catalog refreshes until the manifest changes. Make this visible in logs or metrics.
- 503 for a dataset the manifest loads but no index contains yet, e.g. on first startup, after adding a scope, or added to a loaded scope since its index was built. Only the scopes a query needs count, so a scope failing to load doesn't affect queries that don't need it. A dataset the manifest doesn't know is still a 422.
- `searched` in the `/v2/match` response: `{name, version}` per index in which the query selected a dataset
  - to decide: report from the indexed catalog (can be stale) or from the aggregation buckets (leaves out empty indexes)
- `/catalog` serving the indexed view (https://github.com/opensanctions/yente/issues/1340)
- validate `YENTE_DEFAULT_DATASET` on startup - removed for now
- empty loads replacing good indexes: today an empty index is rolled into the alias as a success. Options looked at so far:
  - refuse empty rollovers, which needs a policy for datasets that are legitimately empty
  - match the searched indexes exactly, using doc counts

## Not in this branch

- the same entity ID in indexes of disjoint scopes, e.g. a merged `NK-` entity in both the `sanctions` and `peps` collection exports, or a custom dataset reusing a canonical ID
- dropping indexes of scopes no longer loaded before loading new ones: the same-scope rule makes this unnecessary
