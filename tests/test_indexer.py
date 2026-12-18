from datetime import UTC, datetime
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest
import pytest_asyncio

from tests.conftest import (
    PARTEISPENDEN_MANIFEST,
    ZALA_MANIFEST,
    build_index_alias_name_for_fixture,
    metric_reader,
    patch_yente_catalog,
)
from yente import settings
from yente.data import get_catalog
from yente.data.manifest import Manifest
from yente.data.metrics import update_dataset_version_metric
from yente.provider import SearchProvider
from yente.search.indexer import (
    META_INDEXED_AT,
    META_INDEXED_VERSION,
    delete_old_indices,
    update_index,
)
from yente.search.mapping import INDEX_SETTINGS, make_entity_mapping
from yente.search.versions import build_index_name, parse_index_name

INITIAL_LAST_EXPORT_ISO = "2026-05-15T12:34:56+00:00"
UPDATED_LAST_EXPORT_ISO = "2026-06-10T08:00:00+00:00"


def _zala_manifest_with_last_export(version: str, last_export_iso: str) -> Manifest:
    # Pin `version` explicitly: otherwise yente derives it from the local
    # entities file's mtime, which doesn't change with `last_export`.
    data = ZALA_MANIFEST.model_dump(mode="json")
    data["datasets"][0]["version"] = version
    data["datasets"][0]["last_export"] = last_export_iso
    return Manifest.model_validate(data)


ZALA_WITH_INITIAL_LAST_EXPORT_MANIFEST = _zala_manifest_with_last_export(
    "v1", INITIAL_LAST_EXPORT_ISO
)
ZALA_WITH_UPDATED_LAST_EXPORT_MANIFEST = _zala_manifest_with_last_export(
    "v2", UPDATED_LAST_EXPORT_ISO
)


@pytest_asyncio.fixture(scope="function")
async def zala_with_last_export(monkeypatch):
    monkeypatch.setattr(
        settings,
        "ENTITY_INDEX",
        build_index_alias_name_for_fixture("zala-last-export"),
    )
    async with patch_yente_catalog(ZALA_WITH_INITIAL_LAST_EXPORT_MANIFEST):
        await update_index()
        yield


def _gauge_values_by_dataset(metric_name: str) -> dict[str, float]:
    """Return a {dataset -> value} dict of the most recent values for the named
    gauge across all `dataset` attribute labels."""
    result: dict[str, float] = {}
    data = metric_reader.get_metrics_data()
    if data is None:
        return result
    for rm in data.resource_metrics:
        for sm in rm.scope_metrics:
            for metric in sm.metrics:
                if metric.name != metric_name:
                    continue
                for point in metric.data.data_points:
                    dataset = point.attributes.get("dataset")
                    if dataset is not None:
                        result[dataset] = point.value
    return result


@pytest.mark.asyncio
async def test_index_entities_writes_last_export_to_metadata(
    zala_with_last_export,
    search_provider: SearchProvider,
):
    """index_entities should write dataset.model.last_export into the index
    `_meta` so it survives the load and can be read back."""
    catalog = await get_catalog()
    dataset = catalog.require("zala")
    assert dataset.model.version is not None
    index = build_index_name(dataset.name, dataset.model.version)
    metadata = await search_provider.get_index_metadata(index)
    assert metadata.get("last_export") == dataset.model.last_export.isoformat()


@pytest.mark.asyncio
async def test_reindex_with_new_last_export_updates_gauge(
    zala_with_last_export,
    search_provider: SearchProvider,
):
    """After re-loading the catalog with a newer `last_export`, the indexer
    creates a fresh index (the version is derived from `last_export`) and the
    gauge moves to the new timestamp."""
    # First load (via the fixture) — gauge should reflect the initial export.
    initial_values = _gauge_values_by_dataset("yente.data.indexed_dataset_version_time")
    assert initial_values.get("zala") == int(
        datetime.fromisoformat(INITIAL_LAST_EXPORT_ISO).timestamp()
    )

    # Re-load the catalog with a bumped last_export and re-index.
    async with patch_yente_catalog(ZALA_WITH_UPDATED_LAST_EXPORT_MANIFEST):
        await update_index()

    updated_values = _gauge_values_by_dataset("yente.data.indexed_dataset_version_time")
    assert updated_values.get("zala") == int(
        datetime.fromisoformat(UPDATED_LAST_EXPORT_ISO).timestamp()
    )


@pytest.mark.asyncio
async def test_update_dataset_version_metric_missing_metadata(
    search_provider: SearchProvider,
):
    """When the index has no `last_export` in `_meta`, no gauge value should be
    emitted for the dataset (the function logs a warning and returns)."""
    temp_index = settings.INDEX_NAME + "-metric-missing-meta"
    await search_provider.create_index(
        temp_index, mappings=make_entity_mapping(), settings=INDEX_SETTINGS
    )
    try:
        await update_dataset_version_metric(
            "dataset-with-no-meta", temp_index, search_provider
        )
        values = _gauge_values_by_dataset("yente.data.indexed_dataset_version_time")
        assert "dataset-with-no-meta" not in values
    finally:
        await search_provider.delete_index(temp_index)


def _manifest_for_version(
    base_manifest: Manifest,
    version: str,
    *,
    last_export_iso: str | None = None,
    load: bool = True,
) -> Manifest:
    data = base_manifest.model_dump(mode="json")
    data["datasets"][0]["version"] = version
    data["datasets"][0]["load"] = load
    if last_export_iso is not None:
        data["datasets"][0]["last_export"] = last_export_iso
    return Manifest.model_validate(data)


def _multi_dataset_manifest(zala_version: str, partei_version: str) -> Manifest:
    zala_ds = ZALA_MANIFEST.model_dump(mode="json")["datasets"][0]
    zala_ds["version"] = zala_version
    partei_ds = PARTEISPENDEN_MANIFEST.model_dump(mode="json")["datasets"][0]
    partei_ds["version"] = partei_version
    return Manifest.model_validate({"datasets": [zala_ds, partei_ds]})


def _isolated_entity_alias(monkeypatch: pytest.MonkeyPatch, name: str) -> str:
    alias = build_index_alias_name_for_fixture(f"{name}-{uuid4().hex[:8]}")
    monkeypatch.setattr(settings, "ENTITY_INDEX", alias)
    return alias


async def _list_entity_indices(provider: SearchProvider, alias: str) -> set[str]:
    return {
        index
        for index in await provider.get_all_indices()
        if index.startswith(f"{alias}-")
    }


def test_retain_old_indices_default_and_validation(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv("YENTE_RETAIN_OLD_INDICES", raising=False)
    assert settings.parse_non_negative_int("YENTE_RETAIN_OLD_INDICES", 0) == 0

    monkeypatch.setenv("YENTE_RETAIN_OLD_INDICES", "0")
    assert settings.parse_non_negative_int("YENTE_RETAIN_OLD_INDICES", 0) == 0

    monkeypatch.setenv("YENTE_RETAIN_OLD_INDICES", "2")
    assert settings.parse_non_negative_int("YENTE_RETAIN_OLD_INDICES", 0) == 2

    for invalid in ("-1", "abc", "1.5"):
        monkeypatch.setenv("YENTE_RETAIN_OLD_INDICES", invalid)
        with pytest.raises(ValueError, match="YENTE_RETAIN_OLD_INDICES"):
            settings.parse_non_negative_int("YENTE_RETAIN_OLD_INDICES", 0)


@pytest.mark.asyncio
async def test_index_entities_writes_completion_metadata(
    monkeypatch: pytest.MonkeyPatch,
    search_provider: SearchProvider,
):
    _isolated_entity_alias(monkeypatch, "completion-meta")
    manifest = _manifest_for_version(
        ZALA_MANIFEST, "2026.05.15_v1", last_export_iso=INITIAL_LAST_EXPORT_ISO
    )
    async with patch_yente_catalog(manifest):
        await update_index()
        index = build_index_name("zala", "2026.05.15_v1")
        metadata = await search_provider.get_index_metadata(index)
        assert metadata.get("last_export") == INITIAL_LAST_EXPORT_ISO
        assert (
            metadata.get(META_INDEXED_VERSION)
            == parse_index_name(index).dataset_version
        )
        indexed_at = metadata.get(META_INDEXED_AT)
        assert isinstance(indexed_at, str)
        parsed = datetime.fromisoformat(indexed_at)
        assert parsed.tzinfo is not None


@pytest.mark.asyncio
async def test_first_rollover_backfills_pre_upgrade_active_index_metadata(
    monkeypatch: pytest.MonkeyPatch,
    search_provider: SearchProvider,
):
    alias = _isolated_entity_alias(monkeypatch, "backfill-pre-upgrade")
    monkeypatch.setattr(settings, "RETAIN_OLD_INDICES", 1)

    manifest_v1 = _manifest_for_version(
        ZALA_MANIFEST, "v1", last_export_iso=INITIAL_LAST_EXPORT_ISO
    )
    async with patch_yente_catalog(manifest_v1):
        await update_index()

    index_v1 = build_index_name("zala", "v1")
    # Simulate a pre-upgrade active index that only had last_export in _meta.
    await search_provider.set_index_metadata(
        index_v1, {"last_export": INITIAL_LAST_EXPORT_ISO}
    )

    manifest_v2 = _manifest_for_version(
        ZALA_MANIFEST, "v2", last_export_iso=UPDATED_LAST_EXPORT_ISO
    )
    async with patch_yente_catalog(manifest_v2):
        await update_index()

    index_v2 = build_index_name("zala", "v2")
    assert await _list_entity_indices(search_provider, alias) == {index_v1, index_v2}
    assert set(await search_provider.get_alias_indices(alias)) == {index_v2}

    meta_v1 = await search_provider.get_index_metadata(index_v1)
    meta_v2 = await search_provider.get_index_metadata(index_v2)
    assert meta_v1.get("last_export") == INITIAL_LAST_EXPORT_ISO
    assert meta_v1.get(META_INDEXED_VERSION) == "v1"
    assert datetime.fromisoformat(meta_v1[META_INDEXED_AT]) < datetime.fromisoformat(
        meta_v2[META_INDEXED_AT]
    )


@pytest.mark.asyncio
async def test_delete_old_indices_default_zero_deletes_all_unaliased(
    monkeypatch: pytest.MonkeyPatch,
    search_provider: SearchProvider,
):
    alias = _isolated_entity_alias(monkeypatch, "retain-zero")
    monkeypatch.setattr(settings, "RETAIN_OLD_INDICES", 0)

    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v1")):
        await update_index()
    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v2")):
        await update_index()

    index_v2 = build_index_name("zala", "v2")
    assert await _list_entity_indices(search_provider, alias) == {index_v2}
    assert set(await search_provider.get_alias_indices(alias)) == {index_v2}


@pytest.mark.asyncio
async def test_delete_old_indices_retains_top_n_per_dataset_ordered_by_indexed_at(
    monkeypatch: pytest.MonkeyPatch,
    search_provider: SearchProvider,
):
    alias = _isolated_entity_alias(monkeypatch, "retain-per-dataset")
    monkeypatch.setattr(settings, "RETAIN_OLD_INDICES", 1)

    async with patch_yente_catalog(_multi_dataset_manifest("v2", "p1")):
        await update_index()
    # Force-index v10 because DatasetUpdater compares versions lexicographically ("v10" < "v2").
    async with patch_yente_catalog(_multi_dataset_manifest("v10", "p2")):
        await update_index(force=True)
    async with patch_yente_catalog(_multi_dataset_manifest("v3", "p3")):
        await update_index()

    zala_v10 = build_index_name("zala", "v10")
    zala_v3 = build_index_name("zala", "v3")
    partei_p2 = build_index_name("parteispenden", "p2")
    partei_p3 = build_index_name("parteispenden", "p3")

    # Even though "v2" > "v10" lexicographically, v10 has a newer indexed_at than v2.
    assert await _list_entity_indices(search_provider, alias) == {
        zala_v10,
        zala_v3,
        partei_p2,
        partei_p3,
    }
    assert set(await search_provider.get_alias_indices(alias)) == {zala_v3, partei_p3}


@pytest.mark.asyncio
async def test_delete_old_indices_deletes_invalid_non_scope_incompatible_and_incomplete(
    monkeypatch: pytest.MonkeyPatch,
    search_provider: SearchProvider,
):
    alias = _isolated_entity_alias(monkeypatch, "retain-eligibility")
    monkeypatch.setattr(settings, "RETAIN_OLD_INDICES", 2)

    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v1")):
        await update_index()
    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v2")):
        await update_index()

    index_v1 = build_index_name("zala", "v1")
    index_v2 = build_index_name("zala", "v2")

    invalid_index = f"{alias}-notvalidname"
    removed_dataset_index = build_index_name("removed_ds", "v1")
    incompatible_index = f"{alias}-zala-000a000000-v9"
    missing_meta_index = build_index_name("zala", "v3")
    crashed_clone_index = build_index_name("zala", "v4")

    for bad_index in (
        invalid_index,
        removed_dataset_index,
        incompatible_index,
        missing_meta_index,
        crashed_clone_index,
    ):
        await search_provider.create_index(
            bad_index, mappings=make_entity_mapping(), settings=INDEX_SETTINGS
        )

    # Simulate an incompatible index that had complete metadata for its own version.
    await search_provider.set_index_metadata(
        incompatible_index,
        {
            META_INDEXED_VERSION: "v9",
            META_INDEXED_AT: datetime.now(UTC).isoformat(),
        },
    )
    # Simulate a crashed clone carrying the parent's indexed_version ("v2" != "v4").
    await search_provider.set_index_metadata(
        crashed_clone_index,
        {
            META_INDEXED_VERSION: "v2",
            META_INDEXED_AT: datetime.now(UTC).isoformat(),
        },
    )

    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v2")):
        catalog = await get_catalog()
        await delete_old_indices(search_provider, catalog)

    # All invalid/non-scope/incompatible/incomplete indices are deleted; v1 is still kept.
    assert await _list_entity_indices(search_provider, alias) == {index_v1, index_v2}
    assert set(await search_provider.get_alias_indices(alias)) == {index_v2}


@pytest.mark.asyncio
async def test_delete_old_indices_waits_grace_period_when_not_testing(
    monkeypatch: pytest.MonkeyPatch,
    search_provider: SearchProvider,
):
    alias = _isolated_entity_alias(monkeypatch, "grace-period")
    monkeypatch.setattr(settings, "RETAIN_OLD_INDICES", 1)

    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v1")):
        await update_index()
    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v2")):
        await update_index()

    extra_old = build_index_name("zala", "v0")
    await search_provider.create_index(
        extra_old, mappings=make_entity_mapping(), settings=INDEX_SETTINGS
    )
    await search_provider.set_index_metadata(
        extra_old,
        {
            META_INDEXED_VERSION: "v0",
            META_INDEXED_AT: "2020-01-01T00:00:00+00:00",
        },
    )

    sleep_mock = AsyncMock()
    monkeypatch.setattr(settings, "TESTING", False)
    with patch("yente.search.indexer.asyncio.sleep", sleep_mock):
        async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v2")):
            catalog = await get_catalog()
            await delete_old_indices(search_provider, catalog)

    sleep_mock.assert_awaited_once_with(10)
    assert extra_old not in await _list_entity_indices(search_provider, alias)


@pytest.mark.asyncio
async def test_reindex_deletes_stale_unaliased_target_index_before_rebuild(
    monkeypatch: pytest.MonkeyPatch,
    search_provider: SearchProvider,
):
    alias = _isolated_entity_alias(monkeypatch, "rebuild-stale-target")
    monkeypatch.setattr(settings, "RETAIN_OLD_INDICES", 1)

    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v1")):
        await update_index()
    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v2")):
        await update_index()

    index_v1 = build_index_name("zala", "v1")
    index_v2 = build_index_name("zala", "v2")

    # Inject a sentinel document into v2, then simulate a rollback back to v1.
    await search_provider.bulk_index(
        [
            {
                "_index": index_v2,
                "_id": "stale-sentinel-doc",
                "_source": {"entity_id": "stale-sentinel-doc"},
            }
        ]
    )
    await search_provider.refresh(index_v2)
    assert (
        await search_provider.get_document(index_v2, "stale-sentinel-doc") is not None
    )

    await search_provider.rollover_index(alias, index_v1, prefix=f"{alias}-zala-")
    assert set(await search_provider.get_alias_indices(alias)) == {index_v1}

    # Reindexing v2 must delete the unaliased v2 first so stale docs do not survive.
    sleep_mock = AsyncMock()
    monkeypatch.setattr(settings, "TESTING", False)
    with patch("yente.search.indexer.asyncio.sleep", sleep_mock):
        async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v2")):
            await update_index()

    sleep_mock.assert_awaited_once_with(10)
    assert set(await search_provider.get_alias_indices(alias)) == {index_v2}
    assert await search_provider.get_document(index_v2, "stale-sentinel-doc") is None


@pytest.mark.asyncio
async def test_pre_build_pruning_keeps_peak_indices_within_n_plus_1(
    monkeypatch: pytest.MonkeyPatch,
    search_provider: SearchProvider,
):
    alias = _isolated_entity_alias(monkeypatch, "pre-build-peak")
    monkeypatch.setattr(settings, "RETAIN_OLD_INDICES", 2)

    async with patch_yente_catalog(_multi_dataset_manifest("v1", "p1")):
        await update_index()
    async with patch_yente_catalog(_multi_dataset_manifest("v2", "p2")):
        await update_index()
    async with patch_yente_catalog(_multi_dataset_manifest("v3", "p2")):
        await update_index()

    zala_v1 = build_index_name("zala", "v1")
    zala_v2 = build_index_name("zala", "v2")
    zala_v3 = build_index_name("zala", "v3")
    zala_v4 = build_index_name("zala", "v4")
    partei_p1 = build_index_name("parteispenden", "p1")
    partei_p2 = build_index_name("parteispenden", "p2")

    # At rest with N=2: zala has v3 (active) + v2, v1 (retained); partei has p2 + p1.
    assert await _list_entity_indices(search_provider, alias) == {
        zala_v1,
        zala_v2,
        zala_v3,
        partei_p1,
        partei_p2,
    }

    # Spy on create_index so we observe the cluster state right when v4 is allocated.
    observed_zala_before_v4: list[set[str]] = []
    original_create_index = search_provider.create_index

    async def spy_create_index(index: str, *args, **kwargs):
        if index == zala_v4:
            all_indices = await _list_entity_indices(search_provider, alias)
            observed_zala_before_v4.append(
                {idx for idx in all_indices if f"{alias}-zala-" in idx}
            )
        return await original_create_index(index, *args, **kwargs)

    # Update only zala to v4; parteispenden stays at p2 and must keep p1 intact.
    with patch.object(
        type(search_provider), "create_index", side_effect=spy_create_index
    ):
        async with patch_yente_catalog(_multi_dataset_manifest("v4", "p2")):
            await update_index()

    # Right before v4 was created, zala_v1 had already been pruned (only v2 + v3 existed).
    assert observed_zala_before_v4 == [{zala_v2, zala_v3}]
    assert await _list_entity_indices(search_provider, alias) == {
        zala_v2,
        zala_v3,
        zala_v4,
        partei_p1,
        partei_p2,
    }


@pytest.mark.asyncio
async def test_no_pre_build_pruning_on_noop_or_in_place_force_reindex(
    monkeypatch: pytest.MonkeyPatch,
    search_provider: SearchProvider,
):
    alias = _isolated_entity_alias(monkeypatch, "no-prune-noop-force")
    monkeypatch.setattr(settings, "RETAIN_OLD_INDICES", 1)

    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v1")):
        await update_index()
    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v2")):
        await update_index()

    index_v1 = build_index_name("zala", "v1")
    index_v2 = build_index_name("zala", "v2")
    assert await _list_entity_indices(search_provider, alias) == {index_v1, index_v2}

    # No-op reindex (same version, force=False) must keep v1 retained.
    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v2")):
        await update_index(force=False)
    assert await _list_entity_indices(search_provider, alias) == {index_v1, index_v2}

    # In-place forced reindex of already-active v2 must also keep v1 retained.
    async with patch_yente_catalog(_manifest_for_version(ZALA_MANIFEST, "v2")):
        await update_index(force=True)
    assert await _list_entity_indices(search_provider, alias) == {index_v1, index_v2}
