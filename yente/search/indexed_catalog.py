"""Dataset queries resolved against the datasets as they were when each index
behind the entity alias was built.

The datasets that can be queried are those in the scope snapshots of the
indexes behind the alias, and the collections that the manifest's `datasets`
section defines without loading them, like `full`. A dataset that's only in the
available catalog, like a remote catalog's `default` when only `sanctions` is
loaded, or a dataset added to a loaded scope since its index was built, can't
be queried until an index contains it. Neither can the datasets of an index
without a snapshot.

A dataset query is evaluated against one catalog of all queryable datasets.
A manifest collection's children resolve to the indexed datasets of the same
names. The leaf datasets the query selects are then attributed to the indexes
that contain them.

The available catalog rejects manifests that would index a dataset in more
than one scope, so a dataset name is in at most one snapshot. A name in more
than one snapshot leaves the index serving its leaf datasets ambiguous, so a
query that selects them fails rather than search either.
"""

import asyncio
from collections import Counter
from typing import Any

from followthemoney.dataset import (
    DataCatalog,
    DatasetQuery,
    evaluate_query,
)
from followthemoney.dataset import Dataset as FTMDataset

from yente import settings
from yente.data import get_available_catalog
from yente.data.manifest import Catalog, loaded_scopes
from yente.exc import YenteConfigError
from yente.logs import get_logger
from yente.provider import SearchProvider
from yente.search.scope_snapshot import ScopeSnapshot, get_snapshot, snapshot_dataset
from yente.search.versions import parse_index_name

log = get_logger(__name__)


def manifest_collections(available: Catalog) -> list[dict[str, Any]]:
    """The collections defined in the manifest's datasets section that aren't
    loaded themselves, like `full`."""
    if available.manifest is None:
        return []
    collections: list[dict[str, Any]] = []
    for spec in available.manifest.datasets:
        dataset = available.get(spec["name"])
        if dataset is not None and dataset.is_collection and not dataset.model.load:
            collections.append(snapshot_dataset(dataset))
    return collections


class AmbiguousDatasetsError(Exception):
    """A query selects datasets in more than one index's snapshot."""

    def __init__(self, names: set[str]) -> None:
        self.names = names
        super().__init__(
            "Datasets are in more than one index: " + ", ".join(sorted(names))
        )


def ambiguous_leaves(snapshots: list[ScopeSnapshot]) -> set[str]:
    """The leaf datasets in more than one snapshot, or under a collection that
    is, in any of the snapshots it's in."""
    catalogs = [DataCatalog(FTMDataset, s.catalog) for s in snapshots]
    counts = Counter(ds.name for c in catalogs for ds in c.datasets)
    ambiguous: set[str] = set()
    for catalog in catalogs:
        for ds in catalog.datasets:
            if counts[ds.name] > 1:
                ambiguous.update(ds.leaf_names)
    return ambiguous


class IndexedCatalog:
    """The scopes of the indexes behind the entity alias as listed, for one
    available catalog."""

    def __init__(
        self,
        indices: tuple[str, ...],
        available: Catalog,
        snapshots: list[ScopeSnapshot],
    ) -> None:
        self.indices = indices
        self.available = available
        # Where a name is in more than one snapshot, the first is used to
        # evaluate queries, but a query selecting its leaves fails.
        datasets: dict[str, dict[str, Any]] = {}
        for ds in (ds for s in snapshots for ds in s.catalog["datasets"]):
            datasets.setdefault(ds["name"], ds)
        for ds in manifest_collections(available):
            datasets.setdefault(ds["name"], ds)
        self.catalog = DataCatalog(FTMDataset, {"datasets": list(datasets.values())})
        # The leaf datasets of each index.
        self.leaves = {
            s.index: frozenset(
                ds["name"] for ds in s.catalog["datasets"] if not ds.get("children")
            )
            for s in snapshots
        }
        # The scope and index each dataset is indexed in. Of an index without
        # a snapshot, only its scope is known, from the index name.
        self.indexed_in: dict[str, tuple[str, str]] = {}
        for s in snapshots:
            for ds in s.catalog["datasets"]:
                self.indexed_in.setdefault(ds["name"], (s.scope, s.index))
        described = {s.index for s in snapshots}
        for index in indices:
            if index in described:
                continue
            try:
                scope = parse_index_name(index).dataset_name
            except ValueError:
                continue
            self.indexed_in.setdefault(scope, (scope, index))
        self.ambiguous = ambiguous_leaves(snapshots)
        if self.ambiguous:
            log.error(
                "Datasets are in more than one index",
                datasets=sorted(self.ambiguous),
                indices=[s.index for s in snapshots],
            )

    def describes(self, searched: set[str]) -> bool:
        """Whether the catalog describes all the indexes a search ran against,
        so that the datasets it selected for them were right. An index that
        joined the alias since the catalog was built isn't described. An index
        the catalog describes but the search didn't list, like an empty one or
        one since removed from the alias, doesn't change the results."""
        return searched <= set(self.indices)

    def resolve(self, query: DatasetQuery) -> dict[str, set[str]]:
        """The names of the leaf datasets a query selects, by index. Indexes in
        which it selects none are left out.

        Raises InvalidDatasetQuery for a dataset that can't be queried, and
        AmbiguousDatasetsError for datasets in more than one index."""
        selected = {ds.name for ds in evaluate_query(self.catalog, query)}
        if selected & self.ambiguous:
            raise AmbiguousDatasetsError(selected & self.ambiguous)
        by_index: dict[str, set[str]] = {}
        for index, leaves in self.leaves.items():
            names = selected & leaves
            if names:
                by_index[index] = names
        return by_index


def check_scopes_unchanged(indexed: IndexedCatalog, catalog: Catalog) -> None:
    """Reject a catalog that would index a dataset in another scope than the
    one it's indexed in. Otherwise, while the new scope's index has joined the
    alias and the old one hasn't been removed yet, the dataset is in both.
    Moving a dataset to another scope takes two manifest changes: one that
    stops loading the old scope, and once its index is removed, one that loads
    the new scope."""
    for scope in loaded_scopes(catalog):
        for dataset in scope.datasets:
            current = indexed.indexed_in.get(dataset.name)
            if current is None or current[0] == scope.name:
                continue
            indexed_scope, index = current
            raise YenteConfigError(
                f"Dataset {dataset.name!r} is indexed in the scope "
                f"{indexed_scope!r} ({index}). It can't be loaded in the scope "
                f"{scope.name!r} until a manifest without {indexed_scope!r} "
                f"has been indexed and that index removed."
            )


async def check_indexed_scopes(provider: SearchProvider, catalog: Catalog) -> None:
    """check_scopes_unchanged against the indexes behind the alias now."""
    alias_indices = await provider.get_alias_indices(settings.ENTITY_INDEX)
    indices = tuple(sorted(alias_indices))
    indexed = await build_indexed_catalog(provider, indices, catalog)
    check_scopes_unchanged(indexed, catalog)


async def build_indexed_catalog(
    provider: SearchProvider, indices: tuple[str, ...], available: Catalog
) -> IndexedCatalog:
    snapshots: list[ScopeSnapshot] = []
    for index in indices:
        snapshot = await get_snapshot(provider, index)
        if snapshot is None:
            log.warning("Index has no scope snapshot", index=index)
            continue
        snapshots.append(snapshot)
    return IndexedCatalog(indices, available, snapshots)


_indexed_catalog: IndexedCatalog | None = None
_lock = asyncio.Lock()


async def get_indexed_catalog(
    provider: SearchProvider, outdated: IndexedCatalog | None = None
) -> IndexedCatalog:
    """The indexed catalog. It's built from the indexes behind the entity alias
    when first needed, and rebuilt when the available catalog changes, or when
    a request finds the catalog it used outdated and passes it in. Concurrent
    requests finding the same catalog outdated rebuild it once."""
    global _indexed_catalog
    available = await get_available_catalog()
    async with _lock:
        current = _indexed_catalog
        if current is None or current is outdated or current.available is not available:
            alias_indices = await provider.get_alias_indices(settings.ENTITY_INDEX)
            indices = tuple(sorted(alias_indices))
            current = await build_indexed_catalog(provider, indices, available)
            _indexed_catalog = current
    return current


# Lists the indexes a search ran against. Indexes are listed even without a
# match. Empty indexes are not listed.
SEARCHED_INDICES_AGGREGATION = {
    "searched_indices": {"terms": {"field": "_index", "size": 1000, "min_doc_count": 0}}
}


def searched_indices(response: dict[str, Any]) -> set[str]:
    """The indexes a search with SEARCHED_INDICES_AGGREGATION ran against."""
    buckets = response["aggregations"]["searched_indices"]["buckets"]
    return {bucket["key"] for bucket in buckets}
