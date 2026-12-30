"""Tests of the indexing pipeline that need no search index."""

import asyncio
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import orjson
import pytest

from yente import settings
from yente.provider import base
from yente.provider.base import SearchProvider
from yente.provider.exc import SearchProviderError, SearchProviderUnavailableError
from yente.search import pipeline
from yente.search.lock import LockSession

LOCK = LockSession.create()
Failure = Exception | int


class FakeProvider(SearchProvider):
    """Keeps documents in memory. Each bulk request takes one item off `failures`: an
    exception fails the request, a status rejects its first operation."""

    def __init__(self, failures: list[Failure] | None = None) -> None:
        self.failures = failures or []
        self.requests: list[list[bytes]] = []
        self.docs: dict[str, dict[str, Any]] = {}

    async def _bulk_request(self, operations: list[bytes]) -> list[dict[str, Any]]:
        self.requests.append(operations)
        await asyncio.sleep(0)
        failure = self.failures.pop(0) if self.failures else None
        if isinstance(failure, Exception):
            raise failure
        items = []
        for idx, operation in enumerate(operations):
            action, *source = operation.splitlines()
            ((op_type, meta),) = orjson.loads(action).items()
            status = 200
            if idx == 0 and failure is not None:
                status = failure
            elif op_type == "delete":
                status = 200 if self.docs.pop(meta["_id"], None) else 404
            else:
                self.docs[meta["_id"]] = orjson.loads(source[0])
            items.append({op_type: {"status": status}})
        return items


class FakeUpdater:
    def __init__(self, ops: list[dict[str, Any]], is_incremental: bool) -> None:
        self.ops = ops
        self.is_incremental = is_incremental
        self.dataset = SimpleNamespace(name="test", dataset_names=["test"], ns=None)

    async def load(self) -> AsyncIterator[bytes]:
        for op in self.ops:
            yield orjson.dumps(op if self.is_incremental else op["entity"])


def make_op(op: str, id: str, name: str = "Jane Doe") -> dict[str, Any]:
    if op == "DEL":
        return {"op": op, "entity": {"id": id}}
    entity = {
        "id": id,
        "schema": "Person",
        "properties": {"name": [name]},
        "datasets": ["test"],
    }
    return {"op": op, "entity": entity}


async def run(
    provider: SearchProvider, ops: list[dict[str, Any]], is_incremental: bool = False
) -> None:
    updater: Any = FakeUpdater(ops, is_incremental)
    await pipeline.write_entities(provider, updater, "idx", LOCK)


@pytest.fixture(autouse=True)
def fast(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pipeline, "BATCH_SIZE", 10)
    monkeypatch.setattr(base, "BULK_MAX_BACKOFF", 0.0)


@pytest.mark.asyncio
@pytest.mark.parametrize("workers", [1, 2])
async def test_writes_all_entities(
    monkeypatch: pytest.MonkeyPatch, workers: int
) -> None:
    monkeypatch.setattr(settings, "INDEX_WORKERS", workers)
    provider = FakeProvider()
    await run(provider, [make_op("ADD", f"e{i}") for i in range(95)])
    assert set(provider.docs) == {f"e{i}" for i in range(95)}
    assert provider.docs["e0"]["name_parts"]


@pytest.mark.asyncio
async def test_deltas_are_written_in_order(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "INDEX_WORKERS", 2)
    ops = [make_op("MOD", "same", f"Name {i}") for i in range(95)]
    provider = FakeProvider()
    await run(provider, ops, is_incremental=True)
    assert provider.docs["same"]["caption"] == "Name 94"


@pytest.mark.asyncio
async def test_unknown_operation_is_an_error() -> None:
    provider = FakeProvider()
    with pytest.raises(ValueError, match="NOPE"):
        await run(provider, [make_op("NOPE", "e")], is_incremental=True)
    assert provider.docs == {}


@pytest.mark.asyncio
async def test_large_batches_are_split(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pipeline, "BATCH_BYTES", 1)
    provider = FakeProvider()
    await run(provider, [make_op("ADD", f"e{i}") for i in range(10)])
    assert [len(r) for r in provider.requests] == [1] * 10


@pytest.mark.asyncio
async def test_survives_outage() -> None:
    failures: list[Failure] = [SearchProviderUnavailableError("down")] * 5
    provider = FakeProvider([*failures, 429, 503])
    await run(provider, [make_op("ADD", f"e{i}") for i in range(30)])
    assert len(provider.docs) == 30


@pytest.mark.asyncio
async def test_only_rejected_operations_are_sent_again() -> None:
    provider = FakeProvider([429])
    await run(provider, [make_op("ADD", f"e{i}") for i in range(10)])
    assert [len(r) for r in provider.requests] == [10, 1]


@pytest.mark.asyncio
async def test_retry_keeps_the_order_of_deltas() -> None:
    ops = [make_op("MOD", "same", "Old Name"), make_op("MOD", "same", "New Name")]
    provider = FakeProvider([429])
    await run(provider, ops, is_incremental=True)
    assert provider.docs["same"]["caption"] == "New Name"


@pytest.mark.asyncio
async def test_retry_does_not_restore_deleted_entity() -> None:
    ops = [make_op("ADD", "gone"), make_op("DEL", "gone")]
    provider = FakeProvider([429])
    await run(provider, ops, is_incremental=True)
    assert provider.docs == {}


@pytest.mark.asyncio
async def test_repeated_delete_may_find_nothing() -> None:
    ops = [make_op("DEL", "gone")]
    await run(FakeProvider([SearchProviderUnavailableError("timeout")]), ops, True)
    with pytest.raises(SearchProviderError):
        await run(FakeProvider(), ops, True)


@pytest.mark.asyncio
async def test_permanent_error_is_not_retried() -> None:
    provider = FakeProvider([400])
    with pytest.raises(SearchProviderError):
        await run(provider, [make_op("ADD", "e")])
    assert len(provider.requests) == 1


@pytest.mark.asyncio
async def test_gives_up_after_retry_window(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(base, "BULK_RETRY_WINDOW", -1.0)
    provider = FakeProvider([SearchProviderUnavailableError("down")])
    with pytest.raises(SearchProviderUnavailableError):
        await run(provider, [make_op("ADD", "e")])


@pytest.mark.asyncio
async def test_lock_refresh(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unreachable index does not end the refreshes, but a lost lock does."""
    results: list[Any] = [SearchProviderUnavailableError("down"), True]
    results += [False, True, False, False]

    async def refresh_lock(*_: Any) -> bool:
        result = results.pop(0)
        if isinstance(result, Exception):
            raise result
        return bool(result)

    monkeypatch.setattr(pipeline, "refresh_lock", refresh_lock)
    monkeypatch.setattr(pipeline, "LOCK_REFRESH_INTERVAL", 0.0)
    with pytest.raises(RuntimeError, match="lock"):
        await pipeline.keep_lock(FakeProvider(), LOCK)
    assert results == []
