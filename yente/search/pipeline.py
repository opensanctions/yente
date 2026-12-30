"""Writes the entities of a dataset to an index.

Preparing an entity for the index (name analysis, spelling variants) takes much more
CPU time than reading it, and the index takes time to store it. To overlap the two, this
runs as a pipeline: one task reads lines, an executor turns them into serialized bulk
operations, and a full load has several bulk requests in flight at a time.

The reading task does as little as it can, because it shares one process with the
writers: lines go to the executor unparsed.
"""

import asyncio
import multiprocessing
import time
from collections import Counter
from collections.abc import AsyncIterable
from concurrent.futures import Executor, ProcessPoolExecutor, ThreadPoolExecutor
from dataclasses import dataclass
from functools import cache
from typing import Any

import orjson
from followthemoney.namespace import Namespace

from yente import settings
from yente.data.updater import DatasetUpdater
from yente.logs import configure_logging, get_logger
from yente.provider import SearchProvider
from yente.provider.exc import SearchProviderUnavailableError
from yente.search.documents import build_entity_action
from yente.search.lock import LockSession, refresh_lock

log = get_logger(__name__)

# Limits for a single bulk request. Few entities are large, so the first one applies
# most of the time.
BATCH_SIZE = 1000
BATCH_BYTES = 20 * 1024 * 1024
# Must be well below lock.LOCK_EXPIRATION_TIME.
LOCK_REFRESH_INTERVAL = 60.0


@dataclass(frozen=True)
class BuildContext:
    """What a worker needs to know about the dataset. Dataset itself is not picklable."""

    index: str
    dataset_name: str
    dataset_names: frozenset[str]
    namespaced: bool
    is_incremental: bool

    @classmethod
    def create(cls, index: str, updater: DatasetUpdater) -> "BuildContext":
        dataset = updater.dataset
        return cls(
            index=index,
            dataset_name=dataset.name,
            dataset_names=frozenset(dataset.dataset_names),
            namespaced=dataset.ns is not None,
            is_incremental=updater.is_incremental,
        )


@dataclass
class BuiltBatch:
    counts: Counter[str]
    requests: list[list[bytes]]
    seconds: float


@cache
def _get_namespace(name: str) -> Namespace:
    return Namespace(name)


def serialize_action(action: dict[str, Any]) -> bytes:
    """Serialize a bulk action to its line(s) in a bulk request."""
    op_type = action.get("_op_type", "index")
    meta = {"_index": action["_index"], "_id": action["_id"]}
    line = orjson.dumps({op_type: meta}, option=orjson.OPT_APPEND_NEWLINE)
    if op_type == "delete":
        return line
    return line + orjson.dumps(action["_source"], option=orjson.OPT_APPEND_NEWLINE)


def build_batch(context: BuildContext, lines: list[bytes]) -> BuiltBatch:
    """Turn lines from DatasetUpdater.load into the bulk requests to send. Runs in the
    executor."""
    start = time.perf_counter()
    namespace = _get_namespace(context.dataset_name) if context.namespaced else None
    counts: Counter[str] = Counter()
    requests: list[list[bytes]] = []
    size = 0
    for line in lines:
        data = orjson.loads(line)
        op, entity = (
            (data["op"], data["entity"]) if context.is_incremental else ("ADD", data)
        )
        if op not in ("ADD", "MOD", "DEL"):
            raise ValueError(f"Unknown entity operation: {op!r}")
        counts[op] += 1
        action = build_entity_action(
            context.index,
            op,
            entity,
            context.dataset_names,
            context.dataset_name,
            namespace,
        )
        if action is None:
            continue
        operation = serialize_action(action)
        if not requests or size + len(operation) > BATCH_BYTES:
            requests.append([])
            size = 0
        requests[-1].append(operation)
        size += len(operation)
    return BuiltBatch(counts, requests, time.perf_counter() - start)


def create_executor(workers: int) -> Executor:
    if workers == 1:
        return ThreadPoolExecutor(max_workers=1, thread_name_prefix="yente-index")
    # Not "fork": the indexer can run in a thread of the API process, and a fork can
    # copy a lock that another thread holds.
    return ProcessPoolExecutor(
        max_workers=workers,
        mp_context=multiprocessing.get_context("spawn"),
        initializer=configure_logging,
    )


async def keep_lock(provider: SearchProvider, lock_session: LockSession) -> None:
    """Refresh the lock until cancelled. Raises if the lock is lost."""
    while True:
        await asyncio.sleep(LOCK_REFRESH_INTERVAL)
        try:
            # If the response to a refresh gets lost, the client sends it again, and that
            # conflicts with the first one although we still hold the lock. A second call
            # reads the lock again, so it only fails if the lock really is lost.
            if await refresh_lock(provider, lock_session) or await refresh_lock(
                provider, lock_session
            ):
                continue
        except SearchProviderUnavailableError as exc:
            log.warning(f"Could not refresh re-index lock, will try again: {exc}")
            continue
        raise RuntimeError("Failed to refresh re-index lock, aborting re-index")


async def _batched(lines: AsyncIterable[bytes]) -> AsyncIterable[list[bytes]]:
    batch: list[bytes] = []
    async for line in lines:
        batch.append(line)
        if len(batch) >= BATCH_SIZE:
            yield batch
            batch = []
    if batch:
        yield batch


async def write_entities(
    provider: SearchProvider,
    updater: DatasetUpdater,
    index: str,
    lock_session: LockSession,
) -> None:
    """Apply all operations of the updater to the index."""
    workers = settings.INDEX_WORKERS
    # Deltas can touch the same entity more than once, so they must be written in
    # order. In a full load, each entity occurs once and the order does not matter.
    writers = 1 if updater.is_incremental else workers + 1
    context = BuildContext.create(index, updater)
    counts: Counter[str] = Counter()
    build_seconds = 0.0
    write_seconds = 0.0
    start = time.monotonic()
    loop = asyncio.get_running_loop()
    # The bound keeps the reader from running ahead of the index. None ends a writer.
    queue: asyncio.Queue[asyncio.Future[BuiltBatch] | None] = asyncio.Queue(workers)

    async def read() -> None:
        async for lines in _batched(updater.load()):
            await queue.put(loop.run_in_executor(executor, build_batch, context, lines))
        for _ in range(writers):
            await queue.put(None)

    async def write() -> None:
        nonlocal build_seconds, write_seconds
        while (future := await queue.get()) is not None:
            batch = await future
            write_start = time.monotonic()
            for operations in batch.requests:
                await provider.bulk_write(operations, ordered=updater.is_incremental)
            write_seconds += time.monotonic() - write_start
            build_seconds += batch.seconds
            counts.update(batch.counts)
            log.info(f"Index: {counts.total()} entities...", index=index)

    executor = create_executor(workers)
    try:
        async with asyncio.TaskGroup() as group:
            lock_task = group.create_task(keep_lock(provider, lock_session))
            tasks = [group.create_task(read())]
            tasks += [group.create_task(write()) for _ in range(writers)]
            await asyncio.wait(tasks)
            lock_task.cancel()
    except ExceptionGroup as group_exc:
        # The first failure cancels the other tasks, so it is the one that matters.
        raise group_exc.exceptions[0] from group_exc
    finally:
        executor.shutdown(wait=True, cancel_futures=True)

    seconds = time.monotonic() - start
    written = counts.total()
    # If build_utilization is close to 1, more YENTE_INDEX_WORKERS help. If it's
    # write_utilization, the index is the bottleneck.
    log.info(
        f"Indexed {written} entities",
        added=counts["ADD"],
        modified=counts["MOD"],
        deleted=counts["DEL"],
        seconds=round(seconds, 1),
        entities_per_second=round(written / seconds) if seconds > 0 else None,
        build_utilization=round(build_seconds / (seconds * workers), 2),
        write_utilization=round(write_seconds / (seconds * writers), 2),
    )
