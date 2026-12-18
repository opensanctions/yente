import asyncio
import threading
from collections import defaultdict
from collections.abc import AsyncGenerator, AsyncIterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from followthemoney import registry
from followthemoney.exc import FollowTheMoneyException
from followthemoney.names import entity_names
from normality import slugify

from yente import settings
from yente.data import get_catalog
from yente.data.dataset import Dataset
from yente.data.entity import Entity
from yente.data.manifest import Catalog
from yente.data.metrics import update_dataset_version_metric
from yente.data.updater import DatasetUpdater
from yente.data.util import (
    address_token_variants,
    address_tokens,
    deletion_variants,
    entity_weak_names,
    expand_dates,
    index_symbols,
)
from yente.logs import get_logger
from yente.provider import SearchProvider, with_provider
from yente.search import audit_log
from yente.search.audit_log import AuditLogEventType, get_audit_log_index_name
from yente.search.lock import (
    LockSession,
    acquire_lock,
    get_lock_index_name,
    refresh_lock,
    release_lock,
)
from yente.search.mapping import (
    ADDRESS_TOKENS_FIELD,
    ADDRESS_VARIANTS_FIELD,
    INDEX_SETTINGS,
    NAME_JOINED_FIELD,
    NAME_PART_FIELD,
    NAME_SYMBOLS_FIELD,
    NAME_VARIANTS_FIELD,
    make_entity_mapping,
)
from yente.search.versions import (
    IndexInfo,
    build_index_name,
    build_index_name_prefix,
    get_system_version,
    parse_index_name,
)

log = get_logger(__name__)
lock = threading.Lock()

META_INDEXED_VERSION = "indexed_version"
META_INDEXED_AT = "indexed_at"
INDEX_DELETE_GRACE_SECONDS = 10


@dataclass(frozen=True)
class RetainedIndex:
    index: str
    info: IndexInfo
    indexed_at: str
    is_active: bool


class RollbackError(RuntimeError):
    pass


@dataclass(frozen=True)
class RollbackResult:
    dataset: str
    target_index: str
    target_version: str
    previous_index: str | None
    changed: bool


def is_complete_index(index_info: IndexInfo, metadata: dict[str, Any]) -> bool:
    return metadata.get(META_INDEXED_VERSION) == index_info.dataset_version


def _parse_indexed_at(indexed_at: str | None) -> tuple[int, datetime]:
    if not indexed_at:
        return (0, datetime.min.replace(tzinfo=UTC))
    try:
        parsed = datetime.fromisoformat(indexed_at)
    except ValueError:
        return (0, datetime.min.replace(tzinfo=UTC))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return (1, parsed)


def retained_index_sort_key(entry: RetainedIndex) -> tuple[int, datetime, str]:
    has_timestamp, parsed_at = _parse_indexed_at(entry.indexed_at)
    return (has_timestamp, parsed_at, entry.info.dataset_version)


async def backfill_active_index_metadata(
    provider: SearchProvider,
    alias: str,
    dataset_name: str,
    system_version: str,
    fallback_indexed_at: str,
    exclude_index: str,
) -> None:
    """Stamp completion metadata on pre-upgrade active indices before rollover."""
    for aliased_index in await provider.get_alias_indices(alias):
        if aliased_index == exclude_index:
            continue
        try:
            index_info = parse_index_name(aliased_index)
        except ValueError:
            continue
        if (
            index_info.dataset_name != dataset_name
            or index_info.system_version != system_version
        ):
            continue
        existing_meta = await provider.get_index_metadata(aliased_index)
        if is_complete_index(index_info, existing_meta):
            continue
        updated_meta = dict(existing_meta)
        updated_meta[META_INDEXED_VERSION] = index_info.dataset_version
        if not updated_meta.get(META_INDEXED_AT):
            updated_meta[META_INDEXED_AT] = fallback_indexed_at
        await provider.set_index_metadata(aliased_index, updated_meta)


async def delete_indices_with_grace_period(
    provider: SearchProvider,
    to_delete: dict[str, tuple[str, IndexInfo | None]],
) -> None:
    if not to_delete:
        return
    if not settings.TESTING:
        # An in-flight search resolves the alias once and then reads the index
        # in its fetch phase. Deleting the index before that phase ends fails
        # the search with a missing search context. Waiting before the delete
        # gives in-flight searches time to complete.
        await asyncio.sleep(INDEX_DELETE_GRACE_SECONDS)
    for index, (message, info) in to_delete.items():
        log.info(message, index=index)
        await audit_log.log_audit_message(
            provider,
            AuditLogEventType.CLEANUP_INDEX_DELETED,
            index=index,
            dataset=info.dataset_name if info else None,
            dataset_version=info.dataset_version if info else None,
            message=message,
        )
        await provider.delete_index(index)


async def prune_dataset_indices_before_build(
    provider: SearchProvider,
    dataset_name: str,
    next_index: str,
) -> None:
    """Delete any stale unaliased target index and trim retained indices for
    `dataset_name` to `RETAIN_OLD_INDICES - 1` so peak disk stays at `N + 1`."""
    aliased = set(await provider.get_alias_indices(settings.ENTITY_INDEX))
    if next_index in aliased:
        return

    current_system_version = get_system_version()
    retain_limit = settings.RETAIN_OLD_INDICES
    retain_before_build = max(0, retain_limit - 1)
    to_delete: dict[str, tuple[str, IndexInfo | None]] = {}
    eligible: list[RetainedIndex] = []

    for index in await provider.get_all_indices():
        if not index.startswith(settings.ENTITY_INDEX):
            continue
        if index in [get_audit_log_index_name(), get_lock_index_name()]:
            continue
        if index in aliased:
            continue

        try:
            index_info = parse_index_name(index)
        except ValueError:
            continue

        if index_info.dataset_name != dataset_name:
            continue

        if index == next_index:
            message = f"Deleting existing unaliased target index {index} before rebuild"
            to_delete[index] = (message, index_info)
            continue

        if retain_limit == 0:
            continue

        if index_info.system_version != current_system_version:
            message = (
                f"Deleting incompatible index {index} "
                f"(system version {index_info.system_version})"
            )
            to_delete[index] = (message, index_info)
            continue

        metadata = await provider.get_index_metadata(index)
        if not is_complete_index(index_info, metadata):
            to_delete[index] = (f"Deleting incomplete index {index}", index_info)
            continue

        eligible.append(
            RetainedIndex(
                index=index,
                info=index_info,
                indexed_at=str(metadata.get(META_INDEXED_AT) or ""),
                is_active=False,
            )
        )

    if retain_limit > 0:
        eligible.sort(key=retained_index_sort_key, reverse=True)
        for excess in eligible[retain_before_build:]:
            message = (
                f"Deleting old index {excess.index} before build "
                f"to stay within retention limit ({retain_limit})"
            )
            to_delete[excess.index] = (message, excess.info)

    await delete_indices_with_grace_period(provider, to_delete)


def build_entity_action(
    index: str,
    op_code: str,
    entity_data: dict[str, Any],
    datasets: set[str],
    dataset: Dataset,
) -> dict[str, Any] | None:
    """Build a single bulk action dict from a raw entity op, or None on error."""
    if op_code == "DEL":
        return {
            "_op_type": "delete",
            "_index": index,
            "_id": entity_data["id"],
        }
    try:
        entity = Entity.from_dict(entity_data)
        entity.datasets = entity.datasets.intersection(datasets)
        if not len(entity.datasets):
            entity.datasets.add(dataset.name)
        if dataset.ns is not None:
            entity = dataset.ns.apply(entity)
        return {
            "_index": index,
            "_id": entity.id,
            "_source": build_indexable_entity_doc(entity),
        }
    except FollowTheMoneyException as exc:
        log.error(f"Invalid entity: {exc}", data=entity_data)
        return None


async def iter_entity_docs(
    updater: DatasetUpdater, index: str
) -> AsyncGenerator[dict[str, Any], None]:
    dataset = updater.dataset
    datasets = set(dataset.dataset_names)
    idx = 0
    ops: dict[str, int] = {"ADD": 0, "DEL": 0, "MOD": 0}
    async for data in updater.load():
        if idx % 1000 == 0 and idx > 0:
            log.info(f"Index: {idx} entities...", index=index)
        op_code = data["op"]
        idx += 1
        ops[op_code] += 1
        action = build_entity_action(index, op_code, data["entity"], datasets, dataset)
        if action is not None:
            yield action
    log.info(
        f"Indexed {idx} entities",
        added=ops["ADD"],
        modified=ops["MOD"],
        deleted=ops["DEL"],
    )


def build_indexable_entity_doc(entity: Entity) -> dict[str, Any]:
    doc = entity.to_dict(matchable=True)
    entity_id = doc.pop("id")
    doc["entity_id"] = entity_id

    # Total number of values in the entity, used to up-score on
    # large (i.e. important) entities.
    doc["entity_values_count"] = sum([len(v) for v in doc["properties"].values()])

    name_parts: set[str] = set()
    name_symbols: set[str] = set()
    name_joined: set[str] = set()
    name_variants: set[str] = set()
    names = entity_names(
        entity, infer_initials=False, phonetics=False, consolidate=False
    )
    for name in names:
        name_symbols.update(index_symbols(name.symbols))
        comparables = [part.comparable for part in name.parts]
        for comparable in comparables:
            if comparable not in name_parts:
                name_parts.add(comparable)
                name_variants.update(deletion_variants(comparable))
        if len(comparables) > 0:
            name_joined.add("".join(comparables))

    for weak in entity_weak_names(entity):
        name_parts.add(weak)

    doc[NAME_PART_FIELD] = list(name_parts)
    doc[NAME_SYMBOLS_FIELD] = list(name_symbols)
    doc[NAME_JOINED_FIELD] = list(name_joined)
    doc[NAME_VARIANTS_FIELD] = list(name_variants)
    tokens = address_tokens(entity)
    doc[ADDRESS_TOKENS_FIELD] = list(tokens)
    doc[ADDRESS_VARIANTS_FIELD] = list(address_token_variants(tokens))
    if registry.date.group is not None:
        doc[registry.date.group] = expand_dates(doc.pop(registry.date.group, []))
    doc["text"] = entity.pop("indexText")
    return doc


async def get_index_version(provider: SearchProvider, dataset: Dataset) -> str | None:
    """Return the currently indexed version of a given dataset."""
    versions: list[str] = []
    for index in await provider.get_alias_indices(settings.ENTITY_INDEX):
        try:
            index_info = parse_index_name(index)
            if index_info.system_version != get_system_version():
                log.debug("Skipping index with mismatched system version", index=index)
                continue
            if index_info.dataset_name == dataset.name:
                versions.append(index_info.dataset_version)
        except ValueError:
            log.warning("Skipping index with invalid name", index=index)
    if len(versions) == 0:
        return None
    # Return the oldest version of the index. If multiple versions are linked to the
    # alias, it's a sign that a previous index update failed. So we're erring on the
    # side of caution and returning the oldest version.
    return min(versions)


async def index_entities(
    provider: SearchProvider, dataset: Dataset, force: bool, lock_session: LockSession
) -> None:
    """Index entities in a particular dataset, with versioning of the index."""
    alias = settings.ENTITY_INDEX
    base_version = await get_index_version(provider, dataset)
    updater = await DatasetUpdater.build(dataset, base_version, force_full=force)
    if not updater.needs_update():
        if updater.dataset.model.load:
            log.info("No update needed", dataset=dataset.name, version=base_version)
        return
    log.info(
        "Indexing entities",
        dataset=dataset.name,
        url=dataset.model.entities_url,
        version=updater.target_version,
        base_version=updater.base_version,
        incremental=updater.is_incremental,
        # delta_urls=updater.delta_urls,
        force=force,
    )
    next_index = build_index_name(dataset.name, updater.target_version)
    if not force and await provider.exists_index_alias(alias, next_index):
        log.info("Index is up to date.", index=next_index)
        return

    await prune_dataset_indices_before_build(provider, dataset.name, next_index)

    is_partial_reindex = updater.is_incremental and not force

    await audit_log.log_audit_message(
        provider,
        AuditLogEventType.REINDEX_STARTED,
        index=next_index,
        dataset=dataset.name,
        dataset_version=updater.target_version,
        message=f"{'Incremental' if is_partial_reindex else 'Full'} reindex of {dataset.name} to {next_index} started",
    )

    if is_partial_reindex:
        assert updater.base_version is not None, (
            "Expected base version to be set for partial reindex"
        )
        base_index = build_index_name(dataset.name, updater.base_version)
        await provider.clone_index(base_index, next_index)
    else:
        # Note: this will only create the index if it doesn't already exist.
        # The implication of this is that the index is not re-created, even if --force is used.
        await provider.create_index(
            next_index, mappings=make_entity_mapping(), settings=INDEX_SETTINGS
        )

    try:
        docs = iter_entity_docs(updater, next_index)

        # Little wrapper to refresh the lock every now and then
        async def refresh_lock_iterator(
            it: AsyncIterable[dict[str, Any]],
        ) -> AsyncIterable[dict[str, Any]]:
            idx = 0
            async for item in it:
                idx += 1
                # Refresh the lock every 50,000 documents. Should be enough not to
                # lose the lock, expiration time is lock.LOCK_EXPIRATION_TIME (currently 10 minutes)
                if idx % 50000 == 0:
                    lock_refreshed = await refresh_lock(provider, lock_session)
                    if not lock_refreshed:
                        raise RuntimeError(
                            "Failed to refresh re-index lock, aborting re-index"
                        )
                yield item

        await provider.bulk_index(refresh_lock_iterator(docs))
        await audit_log.log_audit_message(
            provider,
            AuditLogEventType.REINDEX_COMPLETED,
            index=next_index,
            dataset=dataset.name,
            dataset_version=updater.target_version,
            message=f"{'Incremental' if is_partial_reindex else 'Full'} reindex of {dataset.name} to {next_index} completed",
        )

    except Exception as exc:
        detail = getattr(exc, "detail", str(exc))
        log.exception(
            f"Indexing error: {detail}",
            dataset=dataset.name,
            index=next_index,
        )
        await audit_log.log_audit_message(
            provider,
            AuditLogEventType.REINDEX_FAILED,
            index=next_index,
            dataset=dataset.name,
            dataset_version=updater.target_version,
            message=f"Failed to index entities to {next_index}: {detail}",
        )

        aliases = await provider.get_alias_indices(alias)
        if next_index not in aliases:
            log.warning("Deleting partial index", index=next_index)
            await provider.delete_index(next_index)
        if updater.is_incremental and not force:
            # This is tricky: try again with a full reindex if the incremental
            # indexing failed
            log.warning("Retrying with full reindex", dataset=dataset.name)
            return await index_entities(
                provider, dataset, force=True, lock_session=lock_session
            )
        raise

    # Always overwrite metadata: a fresh index has none, and a cloned index
    # inherits the source's _meta (mappings can't be overridden in a clone request).
    #
    # Dates in ES documents would normally be stored as timestamps, but index
    # metadata is just an opaque blob — ES doesn't parse or process it. For
    # consistency we store values here exactly as we got them from the catalog.
    next_info = parse_index_name(next_index)
    backfill_dt = datetime.now(UTC)
    await backfill_active_index_metadata(
        provider,
        alias=alias,
        dataset_name=dataset.name,
        system_version=next_info.system_version,
        fallback_indexed_at=backfill_dt.isoformat(),
        exclude_index=next_index,
    )
    next_indexed_at = max(
        datetime.now(UTC), backfill_dt + timedelta(microseconds=1)
    ).isoformat()
    index_metadata: dict[str, Any] = {
        META_INDEXED_VERSION: next_info.dataset_version,
        META_INDEXED_AT: next_indexed_at,
    }
    if dataset.model.last_export is not None:
        index_metadata["last_export"] = dataset.model.last_export.isoformat()
    await provider.set_index_metadata(next_index, index_metadata)

    await provider.refresh(index=next_index)
    dataset_prefix = build_index_name_prefix(dataset.name)
    await provider.rollover_index(
        alias,
        next_index,
        prefix=f"{dataset_prefix}-",
    )
    await audit_log.log_audit_message(
        provider,
        AuditLogEventType.INDEX_ALIAS_ROLLOVER_COMPLETE,
        index=next_index,
        dataset=dataset.name,
        dataset_version=updater.target_version,
        message=f"Alias {alias} prefixed {dataset_prefix} now points to {next_index}",
    )
    log.info(f"Index is now aliased to: {alias}", index=next_index)
    # Also refreshed periodically by update_metrics in a cron — calling it
    # here just makes the gauge reflect a fresh reindex without waiting for
    # the next cron tick.
    await update_dataset_version_metric(dataset.name, next_index, provider)


async def delete_old_indices(provider: SearchProvider, catalog: Catalog) -> None:
    aliased = set(await provider.get_alias_indices(settings.ENTITY_INDEX))
    current_system_version = get_system_version()
    retain_limit = settings.RETAIN_OLD_INDICES
    # Maps each index to delete to the reason and, if the name parses, its info.
    to_delete: dict[str, tuple[str, IndexInfo | None]] = {}
    eligible_by_dataset: dict[str, list[RetainedIndex]] = defaultdict(list)

    for index in await provider.get_all_indices():
        if not index.startswith(settings.ENTITY_INDEX):
            continue
        # The lock and audit log indices live in the same namespace and shouldn't be garbage collected
        # TODO(Leon Handreke): They live in settings.INDEX_NAME, we should be safe actually. Remove this.
        if index in [get_audit_log_index_name(), get_lock_index_name()]:
            continue

        try:
            index_info = parse_index_name(index)
        except ValueError as exc:
            log.warning(f"Invalid index name: {exc}", index=index)
            to_delete[index] = (f"Deleting index {index} due to invalid name", None)
            continue

        dataset = catalog.get(index_info.dataset_name)
        is_loadable = dataset is not None and dataset.model.load
        if not is_loadable:
            if index in aliased:
                message = f"Deleting index {index} due to non-scope dataset"
            else:
                message = f"Deleting orphaned index {index} for non-scope dataset"
            to_delete[index] = (message, index_info)
            continue

        if index in aliased:
            continue

        if retain_limit == 0:
            to_delete[index] = (f"Deleting orphaned index {index}", index_info)
            continue

        if index_info.system_version != current_system_version:
            message = (
                f"Deleting incompatible index {index} "
                f"(system version {index_info.system_version})"
            )
            to_delete[index] = (message, index_info)
            continue

        metadata = await provider.get_index_metadata(index)
        if not is_complete_index(index_info, metadata):
            to_delete[index] = (f"Deleting incomplete index {index}", index_info)
            continue

        eligible_by_dataset[index_info.dataset_name].append(
            RetainedIndex(
                index=index,
                info=index_info,
                indexed_at=str(metadata.get(META_INDEXED_AT) or ""),
                is_active=False,
            )
        )

    for candidates in eligible_by_dataset.values():
        candidates.sort(key=retained_index_sort_key, reverse=True)
        for excess in candidates[retain_limit:]:
            message = (
                f"Deleting old index {excess.index} "
                f"exceeding retention limit ({retain_limit})"
            )
            to_delete[excess.index] = (message, excess.info)

    await delete_indices_with_grace_period(provider, to_delete)


async def list_rollback_candidates(
    provider: SearchProvider,
    dataset_name: str,
) -> list[RetainedIndex]:
    """Return the active index and eligible retained indices for `dataset_name`,
    ordered newest-first by `(indexed_at, dataset_version)`."""
    aliased = set(await provider.get_alias_indices(settings.ENTITY_INDEX))
    dataset_indices: list[tuple[str, IndexInfo, bool]] = []

    for index in await provider.get_all_indices():
        if not index.startswith(settings.ENTITY_INDEX):
            continue
        if index in [get_audit_log_index_name(), get_lock_index_name()]:
            continue
        try:
            index_info = parse_index_name(index)
        except ValueError:
            continue
        if index_info.dataset_name != dataset_name:
            continue
        dataset_indices.append((index, index_info, index in aliased))

    active_system_versions = [
        info.system_version for _, info, is_active in dataset_indices if is_active
    ]
    current_system_version = get_system_version()
    if current_system_version in active_system_versions:
        expected_system_version = current_system_version
    elif active_system_versions:
        expected_system_version = max(active_system_versions)
    else:
        expected_system_version = current_system_version

    candidates: list[RetainedIndex] = []
    for index, index_info, is_active in dataset_indices:
        if index_info.system_version != expected_system_version:
            continue
        metadata = await provider.get_index_metadata(index)
        if not is_active and not is_complete_index(index_info, metadata):
            continue
        candidates.append(
            RetainedIndex(
                index=index,
                info=index_info,
                indexed_at=str(metadata.get(META_INDEXED_AT) or ""),
                is_active=is_active,
            )
        )

    candidates.sort(key=retained_index_sort_key, reverse=True)
    return candidates


def select_rollback_target(
    candidates: list[RetainedIndex],
    dataset_name: str,
    target_version: str | None = None,
) -> tuple[RetainedIndex, RetainedIndex | None]:
    active = next((entry for entry in candidates if entry.is_active), None)
    eligible_old = [entry for entry in candidates if not entry.is_active]

    if target_version is not None:
        normalized_target = slugify(target_version, "-")
        matched_versions = {target_version}
        if normalized_target is not None:
            matched_versions.add(normalized_target)

        if active is not None and active.info.dataset_version in matched_versions:
            return (active, active)

        for entry in eligible_old:
            if entry.info.dataset_version in matched_versions:
                return (entry, active)

        raise RollbackError(
            f"No eligible retained index found for dataset '{dataset_name}' "
            f"version '{target_version}'."
        )

    if not eligible_old:
        raise RollbackError(
            f"No eligible retained indices found for dataset '{dataset_name}'."
        )

    if active is not None:
        active_key = retained_index_sort_key(active)
        earlier = [
            entry
            for entry in eligible_old
            if retained_index_sort_key(entry) < active_key
        ]
        if earlier:
            return (earlier[0], active)

    return (eligible_old[0], active)


async def rollback_index(
    provider: SearchProvider,
    dataset_name: str,
    target_version: str | None = None,
) -> RollbackResult:
    """Atomically move `settings.ENTITY_INDEX` for `dataset_name` to an eligible
    retained index while holding the distributed reindex lock."""
    if not dataset_name or "-" in dataset_name:
        raise RollbackError(f"Invalid dataset name: '{dataset_name}'.")

    lock_session = await acquire_lock(provider)
    if not lock_session:
        raise RollbackError(
            "Failed to acquire reindex lock; another reindex or rollback may be running."
        )
    try:
        candidates = await list_rollback_candidates(provider, dataset_name)
        target, active = select_rollback_target(
            candidates, dataset_name, target_version=target_version
        )
        if target.is_active:
            log.info(
                "Dataset is already active at requested version",
                dataset=dataset_name,
                version=target.info.dataset_version,
                index=target.index,
            )
            return RollbackResult(
                dataset=dataset_name,
                target_index=target.index,
                target_version=target.info.dataset_version,
                previous_index=target.index,
                changed=False,
            )

        alias = settings.ENTITY_INDEX
        if active is not None:
            await backfill_active_index_metadata(
                provider,
                alias,
                dataset_name,
                active.info.system_version,
                datetime.now(UTC).isoformat(),
                exclude_index=target.index,
            )
        dataset_prefix = build_index_name_prefix(dataset_name)
        await provider.rollover_index(
            alias,
            target.index,
            prefix=f"{dataset_prefix}-",
        )
        previous_label = active.index if active is not None else "none"
        await audit_log.log_audit_message(
            provider,
            AuditLogEventType.INDEX_ALIAS_ROLLBACK,
            index=target.index,
            dataset=dataset_name,
            dataset_version=target.info.dataset_version,
            message=(
                f"Rolled back alias {alias} for {dataset_name} "
                f"from {previous_label} to {target.index}"
            ),
        )
        log.info(
            f"Rolled back alias {alias} to index",
            dataset=dataset_name,
            previous_index=previous_label,
            index=target.index,
        )
        await update_dataset_version_metric(dataset_name, target.index, provider)
        return RollbackResult(
            dataset=dataset_name,
            target_index=target.index,
            target_version=target.info.dataset_version,
            previous_index=active.index if active is not None else None,
            changed=True,
        )
    finally:
        await release_lock(provider, lock_session)


async def update_index(force: bool = False) -> None:
    """Reindex all datasets if there is a new version of their data contenst available,
    or create an initial version of the index from scratch."""
    async with with_provider() as provider:
        catalog = await get_catalog()
        log.info("Index update check")
        lock_session = await acquire_lock(provider)
        if not lock_session:
            log.warning("Failed to acquire lock, skipping index update")
            return
        try:
            for dataset in catalog.datasets:
                with lock:
                    await index_entities(
                        provider, dataset, force=force, lock_session=lock_session
                    )

            await delete_old_indices(provider, catalog)
            log.info("Index update complete.")
        finally:
            # It's important to release the lock after the index cleanup operations,
            # because the index cleanup can delete the index that another instance
            # is currently indexing to if not done in the locked section!
            await release_lock(provider, lock_session)


def update_index_threaded(force: bool = False) -> None:
    async def update_in_thread() -> None:
        try:
            await update_index(force=force)
        except (Exception, KeyboardInterrupt):
            log.exception("Index update error")

    thread = threading.Thread(
        target=asyncio.run,
        args=(update_in_thread(),),
        daemon=True,
    )
    thread.start()
    # asyncio.to_thread(update_index, force=force)
