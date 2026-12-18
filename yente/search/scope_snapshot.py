"""Scope snapshots: the catalog of each entity index's scope, as it was when
the index was built.

The live catalog is refreshed before indexes are rebuilt, and yente instances
sharing a search backend can have different catalogs, so the live catalog
doesn't necessarily describe what an index contains. A snapshot records the
scope dataset and every dataset it contains, as used to build the index.

A snapshot is stored in its entity index's `_meta`, so it's created and
deleted with the index. See plans/adr/0001-store-scope-snapshots-in-index-meta.md.
"""

from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

from followthemoney.dataset import Dataset as FTMDataset
from pydantic import BaseModel

from yente.data.dataset import Dataset
from yente.provider import SearchProvider

# The key of the snapshot in an entity index's `_meta`.
SNAPSHOT_META_KEY = "scope_snapshot"

# The dataset fields resolving dataset queries uses. Others, like resources
# and descriptions, would make up most of a snapshot's size, and snapshots are
# kept in the cluster state. auth_token in particular isn't stored.
SNAPSHOT_FIELDS = ("name", "title", "version", "tags", "children")


def snapshot_dataset(dataset: Dataset) -> dict[str, Any]:
    data = FTMDataset(dataset.to_dict()).to_dict()
    return {field: data[field] for field in SNAPSHOT_FIELDS if field in data}


class ScopeSnapshot(BaseModel):
    # The entity index the snapshot describes.
    index: str
    # The name of the scope dataset the index was built from.
    scope: str
    # When the snapshot was written, just before its index joined the alias.
    created_at: datetime
    # The scope dataset and every dataset it contains, as a FollowTheMoney
    # catalog of their SNAPSHOT_FIELDS. Explicitly not other datasets in the
    # available catalog not included in the loaded scope.
    catalog: dict[str, Any]

    @classmethod
    def from_dataset(cls, index: str, scope: Dataset) -> "ScopeSnapshot":
        datasets = sorted(scope.datasets, key=lambda d: d.name)
        return cls(
            index=index,
            scope=scope.name,
            created_at=datetime.now(UTC),
            catalog={"datasets": [snapshot_dataset(ds) for ds in datasets]},
        )

    def to_metadata(self) -> dict[str, Any]:
        """The snapshot as stored in its index's `_meta`. A cloned index
        inherits its source's `_meta`, so the index stored in isn't trusted to
        be the one named in the snapshot, and the name isn't stored."""
        return {SNAPSHOT_META_KEY: self.model_dump(mode="json", exclude={"index"})}


async def get_snapshots(
    provider: SearchProvider, indices: Iterable[str]
) -> dict[str, ScopeSnapshot]:
    """The snapshots of the given entity indexes, by index name. An index
    without one, e.g. one built before snapshots were written, is left out."""
    names = ",".join(indices)
    if not names:
        return {}
    metadata = await provider.get_index_metadata(names, SNAPSHOT_META_KEY)
    return {
        index: ScopeSnapshot.model_validate({**value, "index": index})
        for index, value in metadata.items()
    }
