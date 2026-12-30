"""Dataset queries resolved against the datasets as they were when each index
behind the entity alias was built.

The datasets that can be queried are those in the scope snapshots of the
indexes behind the alias, and the collections that the manifest's `datasets`
section defines without loading them, like `full`. A dataset that's only in the
available catalog can't be queried: like a remote catalog's `default` when only
`sanctions` is loaded, a scope the manifest loads that has no index yet, or a
dataset added to a scope since its index was built. An index without a
snapshot serves no datasets.

The available catalog rejects a manifest `datasets` collection naming a
dataset no loaded scope indexes, so a dataset it names that the indexed
catalog doesn't have will be indexed. A query naming the collection until
then fails as not indexed yet, rather than search fewer datasets than the
collection names.

A dataset query is evaluated against one catalog of the queryable datasets, in
which a dataset's definition comes from the snapshot of the index containing
it. A manifest collection's children resolve to the datasets of the same
names. The leaf datasets the query selects are then attributed to the indexes
that contain them.

The available catalog rejects manifests that would index a dataset in more
than one scope, so a dataset name is in at most one snapshot. A name in more
than one snapshot is logged as an error, and the first snapshot defines it.
"""

import asyncio
from collections import Counter
from collections.abc import Mapping
from typing import Any

from followthemoney.dataset import (
    DataCatalog,
    DatasetQuery,
    evaluate_query,
    validate_query,
)
from followthemoney.dataset import Dataset as FTMDataset

from yente import settings
from yente.data import get_available_catalog
from yente.data.manifest import Catalog, loaded_scopes, manifest_collections
from yente.exc import YenteConfigError
from yente.logs import get_logger
from yente.provider import SearchProvider
from yente.search.scope_snapshot import ScopeSnapshot, get_snapshots, snapshot_dataset

log = get_logger(__name__)


def named_datasets(query: DatasetQuery) -> set[str]:
    """The dataset names a valid query gives, other than tags."""
    if isinstance(query, str):
        return set() if query.startswith("#") else {query}
    if isinstance(query, Mapping):
        return named_datasets(next(iter(query.values())))
    return set().union(*(named_datasets(item) for item in query))


class DatasetsNotIndexedError(Exception):
    """A query names manifest `datasets` collections whose datasets aren't all
    indexed yet."""

    def __init__(self, names: set[str]) -> None:
        self.names = names
        super().__init__("Datasets are not indexed yet: " + ", ".join(sorted(names)))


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
        # Where a name is in more than one snapshot, the first defines it.
        datasets: dict[str, dict[str, Any]] = {}
        for ds in (ds for s in snapshots for ds in s.catalog["datasets"]):
            datasets.setdefault(ds["name"], ds)
        collections = [snapshot_dataset(ds) for ds in manifest_collections(available)]
        for ds in collections:
            datasets.setdefault(ds["name"], ds)
        # The version the manifest gives each of its collections, if any. A
        # collection without one gets a version from when yente started.
        specs = {}
        if available.manifest is not None:
            specs = {spec["name"]: spec for spec in available.manifest.datasets}
        self.collection_versions: dict[str, str | None] = {
            ds["name"]: specs[ds["name"]].get("version") for ds in collections
        }
        # The scope of each index, and the version it was indexed at.
        self.scopes = {s.index: (s.scope, scope_version(s)) for s in snapshots}
        self.catalog = DataCatalog(FTMDataset, {"datasets": list(datasets.values())})
        # The datasets each manifest `datasets` collection names, directly or
        # through another such collection, that aren't indexed yet.
        self.not_indexed: dict[str, set[str]] = {
            ds["name"]: set(ds.get("children", [])) - set(datasets)
            for ds in collections
        }
        changed = True
        while changed:
            changed = False
            for name, pending in self.not_indexed.items():
                for child in self.catalog.require(name).model.children:
                    nested = self.not_indexed.get(child, set())
                    if not nested <= pending:
                        pending.update(nested)
                        changed = True
        # The leaf datasets of each index.
        self.leaves = {
            s.index: frozenset(
                ds["name"] for ds in s.catalog["datasets"] if not ds.get("children")
            )
            for s in snapshots
        }
        # The scope and index each dataset is indexed in.
        self.indexed_in: dict[str, tuple[str, str]] = {}
        for s in snapshots:
            for ds in s.catalog["datasets"]:
                self.indexed_in.setdefault(ds["name"], (s.scope, s.index))
        counts = Counter(ds["name"] for s in snapshots for ds in s.catalog["datasets"])
        duplicated = sorted(name for name, count in counts.items() if count > 1)
        if duplicated:
            log.error(
                "Datasets are in more than one index",
                datasets=duplicated,
                indices=[s.index for s in snapshots],
            )

    def describes(self, searched: set[str]) -> bool:
        """Whether the catalog describes all the indexes a search ran against,
        so that the datasets it selected for them were right. An index that
        joined the alias since the catalog was built isn't described. An index
        the catalog describes but the search didn't list, like an empty one or
        one since removed from the alias, doesn't change the results."""
        return searched <= set(self.indices)

    def not_indexed_for(self, query: DatasetQuery) -> set[str]:
        """The datasets the manifest `datasets` collections a valid query names
        need, but that aren't indexed yet."""
        names = named_datasets(query)
        return set().union(*(self.not_indexed.get(name, set()) for name in names))

    def missing(self, query: DatasetQuery) -> set[str]:
        """The datasets a valid query needs that the catalog doesn't have: the
        datasets it names, and those of the manifest `datasets` collections it
        names."""
        names = named_datasets(query)
        unknown = {name for name in names if self.catalog.get(name) is None}
        return unknown | self.not_indexed_for(query)

    def resolve(self, query: DatasetQuery) -> dict[str, set[str]]:
        """The names of the leaf datasets a query selects, by index. Indexes in
        which it selects none are left out.

        Raises InvalidDatasetQuery for a dataset that can't be queried, and
        DatasetsNotIndexedError for a manifest `datasets` collection whose
        datasets aren't all indexed yet."""
        validate_query(query)
        not_indexed = self.not_indexed_for(query)
        if not_indexed:
            raise DatasetsNotIndexedError(not_indexed)
        selected = {ds.name for ds in evaluate_query(self.catalog, query)}
        by_index: dict[str, set[str]] = {}
        for index, leaves in self.leaves.items():
            names = selected & leaves
            if names:
                by_index[index] = names
        return by_index

    def searched(
        self, query: DatasetQuery, selected: dict[str, set[str]]
    ) -> list[tuple[str, str | None]]:
        """The names and versions of the data a query searched, given the
        datasets it selected by index: the scope of each index, and the
        manifest collections the query names."""
        searched = {self.scopes[index] for index in selected}
        for name in named_datasets(query) & set(self.collection_versions):
            searched.add((name, self.collection_versions[name]))
        return sorted(searched, key=lambda item: item[0])


def scope_version(snapshot: ScopeSnapshot) -> str | None:
    """The version of a snapshot's scope when its index was built."""
    for ds in snapshot.catalog["datasets"]:
        if ds["name"] == snapshot.scope:
            version: str | None = ds.get("version")
            return version
    return None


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
    found = await get_snapshots(provider, indices)
    snapshots: list[ScopeSnapshot] = []
    for index in indices:
        snapshot = found.get(index)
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


async def check_alias_unchanged(
    provider: SearchProvider, indexed: IndexedCatalog
) -> IndexedCatalog:
    """The indexed catalog, rebuilt if the indexes behind the alias have
    changed since `indexed` was built."""
    alias_indices = await provider.get_alias_indices(settings.ENTITY_INDEX)
    if set(alias_indices) == set(indexed.indices):
        return indexed
    return await get_indexed_catalog(provider, outdated=indexed)


# Lists the indexes a search ran against. Indexes are listed even without a
# match. Empty indexes are not listed.
SEARCHED_INDICES_AGGREGATION = {
    "searched_indices": {"terms": {"field": "_index", "size": 1000, "min_doc_count": 0}}
}


def searched_indices(response: dict[str, Any]) -> set[str]:
    """The indexes a search with SEARCHED_INDICES_AGGREGATION ran against."""
    buckets = response["aggregations"]["searched_indices"]["buckets"]
    return {bucket["key"] for bucket in buckets}
