import pytest
import pytest_asyncio
import yaml
from structlog.testing import capture_logs

import yente.data
from tests.conftest import (
    ZALA_MANIFEST,
    build_index_alias_name_for_fixture,
    patch_yente_catalog,
)
from yente import settings
from yente.data import refresh_catalog
from yente.data.dataset import Dataset
from yente.data.manifest import Catalog, Manifest
from yente.exc import YenteConfigError
from yente.provider import SearchProvider
from yente.search.indexer import update_index
from yente.search.scope_snapshot import (
    ScopeSnapshot,
    get_snapshot,
    write_snapshot,
)
from yente.search.versions import parse_index_name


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
async def test_orphaned_snapshots_deleted(
    zala_scope_index: str, search_provider: SearchProvider
):
    orphan = f"{settings.ENTITY_INDEX}-gone-022a041103-1"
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


@pytest_asyncio.fixture
async def zala_move(monkeypatch, search_provider: SearchProvider):
    """zala indexed in the zala_scope scope, under an alias of its own."""
    monkeypatch.setattr(
        settings, "ENTITY_INDEX", build_index_alias_name_for_fixture("zala-move")
    )
    async with patch_yente_catalog(scope_manifest()):
        await update_index()
    yield
    for index in await search_provider.get_alias_indices(settings.ENTITY_INDEX):
        await search_provider.delete_index(index)


async def alias_scopes(provider: SearchProvider) -> list[str]:
    indices = await provider.get_alias_indices(settings.ENTITY_INDEX)
    return sorted(parse_index_name(index).dataset_name for index in indices)


@pytest.mark.asyncio
@pytest.mark.usefixtures("zala_move")
async def test_index_update_skipped_when_dataset_moves_scope(
    search_provider: SearchProvider,
):
    with capture_logs() as logs:
        async with patch_yente_catalog(ZALA_MANIFEST):
            await update_index()
    assert await alias_scopes(search_provider) == ["zala_scope"]
    [error] = [log for log in logs if log["log_level"] == "error"]
    assert error["event"] == "Invalid manifest, skipping index update"


@pytest.mark.asyncio
@pytest.mark.usefixtures("zala_move")
async def test_dataset_moves_scope_in_two_steps(search_provider: SearchProvider):
    async with patch_yente_catalog(Manifest.model_validate({"datasets": []})):
        await update_index()
    assert await alias_scopes(search_provider) == []
    async with patch_yente_catalog(ZALA_MANIFEST):
        await update_index()
    assert await alias_scopes(search_provider) == ["zala"]


@pytest.fixture
def moved_manifest(tmp_path, monkeypatch) -> None:
    """A manifest that loads zala in a scope of its own."""
    path = tmp_path / "manifest.yml"
    path.write_text(yaml.safe_dump(ZALA_MANIFEST.model_dump(mode="json")))
    monkeypatch.setattr(settings, "MANIFEST", str(path))


@pytest.mark.asyncio
@pytest.mark.usefixtures("zala_move", "moved_manifest")
async def test_refresh_rejects_dataset_moving_scope_at_startup(monkeypatch):
    monkeypatch.setattr(yente.data, "_available_catalog", None)
    with pytest.raises(YenteConfigError, match="indexed in the scope 'zala_scope'"):
        await refresh_catalog()


@pytest.mark.asyncio
@pytest.mark.usefixtures("zala_move", "moved_manifest")
async def test_refresh_keeps_catalog_when_dataset_moves_scope(monkeypatch):
    previous = Catalog(Dataset, {})
    monkeypatch.setattr(yente.data, "_available_catalog", previous)
    with capture_logs() as logs:
        await refresh_catalog()
    assert yente.data._available_catalog is previous
    [error] = [log for log in logs if log["log_level"] == "error"]
    assert error["event"] == "Invalid manifest, keeping the previous catalog"
