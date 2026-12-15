import asyncio
import threading
from collections.abc import AsyncGenerator, AsyncIterable
from typing import Any

from followthemoney import registry
from followthemoney.exc import FollowTheMoneyException
from followthemoney.names import entity_names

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
from yente.search.scope_snapshot import (
    ScopeSnapshot,
    delete_orphaned_snapshots,
    get_snapshot,
    write_snapshot,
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


async def backfill_snapshot(provider: SearchProvider, dataset: Dataset) -> None:
    """Write the snapshot of a dataset's index if it was built before snapshots
    were written. Only an index with the live catalog's version of the dataset
    is backfilled, because a new dataset version comes with any change to the
    datasets it contains."""
    if dataset.model.version is None:
        return
    index = build_index_name(dataset.name, dataset.model.version)
    if not await provider.exists_index_alias(settings.ENTITY_INDEX, index):
        return
    if await get_snapshot(provider, index) is not None:
        return
    log.info("Writing scope snapshot of existing index", index=index)
    await write_snapshot(provider, ScopeSnapshot.from_dataset(index, dataset))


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
            await backfill_snapshot(provider, dataset)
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
        await backfill_snapshot(provider, dataset)
        return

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
    index_metadata: dict[str, Any] = {}
    if dataset.model.last_export is not None:
        index_metadata["last_export"] = dataset.model.last_export.isoformat()
    await provider.set_index_metadata(next_index, index_metadata)
    # Written before the index joins the alias, so that every index a search
    # can reach has its snapshot.
    await write_snapshot(provider, ScopeSnapshot.from_dataset(next_index, dataset))

    await provider.refresh(index=next_index)
    dataset_prefix = build_index_name_prefix(dataset.name)
    # FIXME: we're not actually deleting old indexes here any more!
    await provider.rollover_index(
        alias,
        next_index,
        prefix=dataset_prefix,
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
    aliased = await provider.get_alias_indices(settings.ENTITY_INDEX)
    all_indices = await provider.get_all_indices()
    # Maps each index to delete to the reason and, if the name parses, its info.
    to_delete: dict[str, tuple[str, IndexInfo | None]] = {}
    for index in all_indices:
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
        if index not in aliased:
            to_delete[index] = (f"Deleting orphaned index {index}", index_info)
        elif dataset is None or not dataset.model.load:
            message = f"Deleting index {index} due to non-scope dataset"
            to_delete[index] = (message, index_info)

    if to_delete:
        await delete_indices(provider, to_delete)
    remaining = set(all_indices) - set(to_delete)
    await delete_orphaned_snapshots(provider, remaining)


async def delete_indices(
    provider: SearchProvider, to_delete: dict[str, tuple[str, IndexInfo | None]]
) -> None:
    if not settings.TESTING:
        # An in-flight search resolves the alias once and then reads the index
        # in its fetch phase. Deleting the index before that phase ends fails
        # the search with a missing search context. Waiting before the delete
        # gives in-flight searches time to complete.
        await asyncio.sleep(10)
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
