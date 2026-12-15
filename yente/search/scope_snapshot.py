"""Scope snapshots: the catalog of each entity index's scope, as it was when
the index was built.

The live catalog is refreshed before indexes are rebuilt, and yente instances
sharing a search backend can have different catalogs, so the live catalog
doesn't necessarily describe what an index contains. A snapshot records the
scope dataset and every dataset it contains, as used to build the index.

Snapshots are stored as one document per entity index, keyed by index name, in
an index outside the entity index namespace so that entity index cleanup
doesn't treat it as an entity index.
"""

from datetime import UTC, datetime
from typing import Any

from followthemoney.dataset import Dataset as FTMDataset
from pydantic import BaseModel

from yente import settings
from yente.data.dataset import Dataset
from yente.logs import get_logger
from yente.provider import SearchProvider

log = get_logger(__name__)


def snapshot_dataset(dataset: Dataset) -> dict[str, Any]:
    """Leave out yente dataset fields like index_current which won't be kept up to date,
    and auth_token which ought not to be stored in a db mostly for secrets hygiene."""
    return FTMDataset(dataset.to_dict()).to_dict()


class ScopeSnapshot(BaseModel):
    # The entity index the snapshot describes.
    index: str
    # The name of the scope dataset the index was built from.
    scope: str
    # When the snapshot was written. For an index built before snapshots were
    # written, the snapshot is written later, from a live catalog with the
    # same scope version.
    created_at: datetime
    # The scope dataset and every dataset it contains, as serialised in a
    # FollowTheMoney catalog. Explicitly not other datasets in the available
    # catalog not included in the loaded scope.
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


def get_snapshot_index_name() -> str:
    return f"{settings.INDEX_NAME}-scope-snapshots"


async def ensure_snapshot_index(provider: SearchProvider) -> None:
    if get_snapshot_index_name() in await provider.get_all_indices():
        return
    await provider.create_index(
        get_snapshot_index_name(),
        mappings={
            # Snapshots are only fetched by ID, so the datasets aren't indexed.
            "dynamic": "false",
            "properties": {
                "index": {"type": "keyword"},
                "scope": {"type": "keyword"},
                "created_at": {"type": "date"},
            },
        },
        settings={
            "number_of_shards": 1,
            "auto_expand_replicas": settings.INDEX_AUTO_REPLICAS,
        },
    )


async def write_snapshot(provider: SearchProvider, snapshot: ScopeSnapshot) -> None:
    await ensure_snapshot_index(provider)
    await provider.bulk_index(
        [
            {
                "_index": get_snapshot_index_name(),
                "_id": snapshot.index,
                "_source": snapshot.model_dump(mode="json"),
            }
        ]
    )


async def get_snapshot(provider: SearchProvider, index: str) -> ScopeSnapshot | None:
    """The snapshot of an entity index, or None for an index without one, e.g.
    one built before snapshots were written."""
    # A missing snapshot index is also reported as a missing document.
    doc = await provider.get_document(get_snapshot_index_name(), index)
    if doc is None:
        return None
    return ScopeSnapshot.model_validate(doc["_source"])


async def delete_orphaned_snapshots(
    provider: SearchProvider, existing_indices: set[str]
) -> None:
    """Delete the snapshots of entity indexes that no longer exist."""
    snapshot_index = get_snapshot_index_name()
    if snapshot_index not in existing_indices:
        return
    # Search only sees refreshed changes. Without the refresh, snapshots this
    # cleanup already deleted are found again, and deleting a missing
    # document fails the bulk request.
    await provider.refresh(snapshot_index)
    # There is one snapshot per existing entity index, plus those left behind
    # by deleted ones, so this is well below the result window.
    response = await provider.search(
        index=snapshot_index,
        query={"match_all": {}},
        size=settings.MAX_RESULTS,
    )
    actions: list[dict[str, Any]] = []
    for hit in response["hits"]["hits"]:
        if hit["_id"] not in existing_indices:
            log.info("Deleting orphaned scope snapshot", index=hit["_id"])
            actions.append(
                {"_op_type": "delete", "_index": snapshot_index, "_id": hit["_id"]}
            )
    if actions:
        await provider.bulk_index(actions)
