import pytest
import pytest_asyncio

from tests.conftest import (
    ZALA_MANIFEST,
    build_index_alias_name_for_fixture,
    patch_yente_catalog,
)
from yente import settings
from yente.data.dataset import Dataset
from yente.data.manifest import Catalog, Manifest
from yente.provider import SearchProvider
from yente.search.indexer import update_index
from yente.search.scope_snapshot import (
    ScopeSnapshot,
    get_snapshot,
    get_snapshot_index_name,
    write_snapshot,
)


def scope_manifest() -> Manifest:
    """zala, loaded through a collection scope that contains it, next to a
    dataset outside the scope."""
    data = ZALA_MANIFEST.model_dump(mode="json")
    zala = data["datasets"][0]
    zala["tags"] = ["list.sanction"]
    zala["load"] = False
    data["datasets"].append(
        {
            "name": "zala_scope",
            "children": ["zala"],
            "entities_url": zala["entities_url"],
            "version": "1",
            "load": True,
        }
    )
    data["datasets"].append(
        {
            "name": "outside_scope",
            "entities_url": zala["entities_url"],
            "load": False,
        }
    )
    return Manifest.model_validate(data)


@pytest_asyncio.fixture
async def zala_scope_index(monkeypatch, search_provider: SearchProvider):
    monkeypatch.setattr(
        settings, "ENTITY_INDEX", build_index_alias_name_for_fixture("zala-scope")
    )
    async with patch_yente_catalog(scope_manifest()):
        await update_index()
        [index] = await search_provider.get_alias_indices(settings.ENTITY_INDEX)
        yield index


@pytest.mark.asyncio
async def test_indexing_writes_snapshot(
    zala_scope_index: str, search_provider: SearchProvider
):
    snapshot = await get_snapshot(search_provider, zala_scope_index)
    assert snapshot is not None
    assert snapshot.index == zala_scope_index
    assert snapshot.scope == "zala_scope"
    names = [ds["name"] for ds in snapshot.catalog["datasets"]]
    assert "outside_scope" not in names
    zala, zala_scope = snapshot.catalog["datasets"]
    assert zala["name"] == "zala"
    assert zala["tags"] == ["list.sanction"]
    assert zala_scope["name"] == "zala_scope"
    assert zala_scope["children"] == ["zala"]
    assert zala_scope["version"] == "1"


@pytest.mark.asyncio
async def test_backfill_snapshot_of_existing_index(
    zala_scope_index: str, search_provider: SearchProvider
):
    written = await get_snapshot(search_provider, zala_scope_index)
    assert written is not None
    await search_provider.bulk_index(
        [
            {
                "_op_type": "delete",
                "_index": get_snapshot_index_name(),
                "_id": zala_scope_index,
            }
        ]
    )
    assert await get_snapshot(search_provider, zala_scope_index) is None

    # The index is current, so it isn't rebuilt, but gets its snapshot.
    async with patch_yente_catalog(scope_manifest()):
        await update_index()
    assert await search_provider.get_alias_indices(settings.ENTITY_INDEX) == [
        zala_scope_index
    ]
    backfilled = await get_snapshot(search_provider, zala_scope_index)
    assert backfilled is not None
    assert backfilled.catalog == written.catalog
    assert backfilled.created_at > written.created_at


@pytest.mark.asyncio
async def test_orphaned_snapshots_deleted(
    zala_scope_index: str, search_provider: SearchProvider
):
    orphan = f"{settings.ENTITY_INDEX}-gone-021a041103-1"
    snapshot = await get_snapshot(search_provider, zala_scope_index)
    assert snapshot is not None
    await write_snapshot(
        search_provider, ScopeSnapshot(**{**snapshot.model_dump(), "index": orphan})
    )
    assert await get_snapshot(search_provider, orphan) is not None

    async with patch_yente_catalog(scope_manifest()):
        await update_index()
    assert await get_snapshot(search_provider, orphan) is None
    assert await get_snapshot(search_provider, zala_scope_index) is not None


@pytest.mark.asyncio
async def test_get_snapshot_of_unknown_index(search_provider: SearchProvider):
    assert await get_snapshot(search_provider, "no-such-index") is None


def test_snapshot_catalog_round_trip():
    catalog = Catalog(
        Dataset,
        {
            "datasets": [
                {
                    "name": "scope",
                    "children": ["leaf"],
                    "version": "2",
                    "entities_url": "https://example.com/entities.ftm.json",
                    "auth_token": "secret-token",
                    "load": True,
                },
                {"name": "leaf", "version": "1", "tags": ["list.sanction"]},
            ]
        },
    )
    # As written by /catalog.
    catalog.require("scope").model.index_version = "1"
    snapshot = ScopeSnapshot.from_dataset("index", catalog.require("scope"))
    for data in snapshot.catalog["datasets"]:
        for field in ("index_version", "index_current", "load", "entities_url"):
            assert field not in data
    assert "secret-token" not in snapshot.model_dump_json()
    loaded = Catalog(Dataset, snapshot.catalog)
    assert loaded.require("scope").leaf_names == {"leaf"}
    assert loaded.require("scope").model.version == "2"
    assert loaded.require("leaf").model.version == "1"
    assert loaded.require("leaf").model.tags == ["list.sanction"]
