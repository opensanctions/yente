"""Dataset queries resolved against the datasets as they were when each index
behind the entity alias was built.

The datasets that can be queried are those in the scope snapshots of the
indexes behind the alias, and the collections that the manifest's `datasets`
section defines without loading them, like `full`. A dataset that's only in the
available catalog, like a remote catalog's `default` when only `sanctions` is
loaded, or a dataset added to a loaded scope since its index was built, can't
be queried until an index contains it. Neither can the datasets of an index
without a snapshot.

A dataset query is evaluated separately for each index, against a catalog in
which the index's own datasets are as in its snapshot, and every other
queryable dataset is as defined elsewhere, so that every index's catalog knows
the same dataset names. A manifest collection's children resolve to the
index's own datasets. Of the leaf datasets selected in that catalog, only
those the index contains are selected for the index.
"""

import asyncio
from collections.abc import Iterable
from typing import Any

from followthemoney.dataset import (
    DataCatalog,
    DatasetQuery,
    evaluate_query,
)
from followthemoney.dataset import Dataset as FTMDataset

from yente import settings
from yente.data import get_available_catalog
from yente.data.manifest import Catalog
from yente.logs import get_logger
from yente.provider import SearchProvider
from yente.search.scope_snapshot import ScopeSnapshot, get_snapshot, snapshot_dataset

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


class IndexedScope:
    """An index and the catalog its dataset queries are evaluated against."""

    def __init__(
        self, snapshot: ScopeSnapshot, others: Iterable[dict[str, Any]]
    ) -> None:
        self.index = snapshot.index
        self.snapshot = snapshot
        datasets = {ds["name"]: ds for ds in snapshot.catalog["datasets"]}
        self.leaves = frozenset(
            name for name, ds in datasets.items() if not ds.get("children")
        )
        for ds in others:
            datasets.setdefault(ds["name"], ds)
        self.catalog = DataCatalog(FTMDataset, {"datasets": list(datasets.values())})

    def resolve(self, query: DatasetQuery) -> set[str]:
        """The names of the index's leaf datasets that a query selects."""
        selected = evaluate_query(self.catalog, query)
        return {ds.name for ds in selected} & self.leaves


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
        collections = manifest_collections(available)
        indexed = [ds for s in snapshots for ds in s.catalog["datasets"]]
        self.scopes = [IndexedScope(s, collections + indexed) for s in snapshots]
        # Without any index, queries are still checked for unknown datasets.
        self.known: DataCatalog[FTMDataset] | None = None
        if not self.scopes:
            self.known = DataCatalog(FTMDataset, {"datasets": collections})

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

        Raises InvalidDatasetQuery for a dataset that can't be queried."""
        if self.known is not None:
            evaluate_query(self.known, query)
        selected: dict[str, set[str]] = {}
        for scope in self.scopes:
            names = scope.resolve(query)
            if names:
                selected[scope.index] = names
        return selected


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
