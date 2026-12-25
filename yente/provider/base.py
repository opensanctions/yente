import asyncio
import time
from collections.abc import AsyncIterable, Iterable
from typing import Any

from yente.logs import get_logger
from yente.provider.exc import SearchProviderError, SearchProviderUnavailableError

log = get_logger(__name__)

# The statuses of a request or a document that was rejected for a passing reason.
RETRY_STATUS = (429, 502, 503, 504)
# How long to keep retrying a bulk write. This must stay well below
# lock.LOCK_EXPIRATION_TIME: the lock can't be refreshed while the index is down.
BULK_RETRY_WINDOW = 5 * 60.0
BULK_MAX_BACKOFF = 30.0
# Timeout of a single bulk request, in seconds.
BULK_TIMEOUT = 60.0


class SearchProvider:
    async def close(self) -> None:
        raise NotImplementedError

    async def set_index_metadata(self, index: str, metadata: dict[str, Any]) -> None:
        """Replace the index-level metadata dict with `metadata`.

        Note: this is a full replace, not a merge — any keys previously present
        and not in `metadata` will be removed. Callers must pass the complete
        desired metadata.
        """
        raise NotImplementedError

    async def get_index_metadata(self, index: str) -> dict[str, Any]:
        """Return the index-level metadata dict, or an empty dict if none is set."""
        raise NotImplementedError

    async def refresh(self, index: str) -> None:
        """Refresh the index to make changes visible."""
        raise NotImplementedError

    async def get_all_indices(self) -> list[str]:
        """Get a list of all indices in the ElasticSearch cluster."""
        raise NotImplementedError

    async def get_alias_indices(self, alias: str) -> list[str]:
        """Get a list of indices that are aliased to the entity query alias."""
        raise NotImplementedError

    async def rollover_index(self, alias: str, next_index: str, prefix: str) -> None:
        """Remove all existing indices with a given prefix from the alias and
        add the new one."""
        raise NotImplementedError

    async def clone_index(self, base_version: str, target_version: str) -> None:
        """Create a copy of the index with the given name."""
        raise NotImplementedError

    async def create_index(
        self, index: str, mappings: dict[str, Any], settings: dict[str, Any]
    ) -> None:
        """Create a new index if it doesn't exist yet."""
        raise NotImplementedError

    async def delete_index(self, index: str) -> None:
        """Delete a given index if it exists."""
        raise NotImplementedError

    async def exists_index_alias(self, alias: str, index: str) -> bool:
        """Check if an index exists and is linked into the given alias."""
        raise NotImplementedError

    async def check_health(self, index: str) -> bool:
        raise NotImplementedError

    async def search(
        self,
        index: str,
        query: dict[str, Any],
        size: int | None = None,
        from_: int | None = None,
        sort: list[Any] | None = None,
        aggregations: dict[str, Any] | None = None,
        rank_precise: bool = False,
        track_total_hits: bool = True,
    ) -> dict[str, Any]:
        """Search for entities in the index.

        Pass ``track_total_hits=False`` when the caller never reads
        ``hits.total``: the backend can then stop counting matches and skip
        non-competitive documents once the top-``size`` window is full.
        """
        raise NotImplementedError

    async def get_document(self, index: str, doc_id: str) -> dict[str, Any] | None:
        """Get a document by ID using the GET API.

        Returns the document if found, None if not found.
        """
        raise NotImplementedError

    async def bulk_index(
        self, actions: Iterable[dict[str, Any]] | AsyncIterable[dict[str, Any]]
    ) -> None:
        """Perform an iterable of bulk actions to the search index."""
        raise NotImplementedError

    async def _bulk_request(self, operations: list[bytes]) -> list[dict[str, Any]]:
        """Send one bulk request, without retries, and return the result of each
        operation, in order.

        Raises SearchProviderUnavailableError if the same request can succeed later.
        """
        raise NotImplementedError

    async def bulk_write(self, operations: list[bytes], ordered: bool = False) -> None:
        """Write serialized bulk operations, waiting out outages of the index.

        Each operation is the action line and, if it has one, the source line. An
        operation may be sent more than once, so they must all be idempotent: `index`
        and `delete`, but not `create`.

        Set `ordered` if several operations can affect the same document. Everything
        from the first rejected operation on is then sent again, so that a retry can't
        overwrite the result of a later operation.
        """
        deadline = time.monotonic() + BULK_RETRY_WINDOW
        attempt = 0
        while True:
            error: SearchProviderUnavailableError
            try:
                items = await self._bulk_request(operations)
            except SearchProviderUnavailableError as exc:
                error = exc
            else:
                if len(items) != len(operations):
                    raise SearchProviderError(
                        f"Sent {len(operations)} bulk operations, got {len(items)} results"
                    )
                rejected: list[tuple[int, dict[str, Any]]] = []
                for idx, item in enumerate(items):
                    ((op_type, result),) = item.items()
                    status = result["status"]
                    if 200 <= status < 300:
                        continue
                    if status in RETRY_STATUS:
                        rejected.append((idx, result))
                        continue
                    # An earlier attempt may have deleted the document, or the operation
                    # that adds it was just rejected.
                    may_be_missing = attempt > 0 or (ordered and len(rejected) > 0)
                    if op_type == "delete" and status == 404 and may_be_missing:
                        continue
                    raise SearchProviderError(f"Could not index entity: {item!r}")

                if not rejected:
                    return

                if ordered:
                    first_rejected, _ = rejected[0]
                    operations = operations[first_rejected:]
                else:
                    operations = [operations[idx] for idx, _ in rejected]

                _, sample = rejected[-1]
                error = SearchProviderUnavailableError(
                    f"{len(rejected)} document(s) rejected: {sample!r}"
                )

            delay = min(2.0**attempt, BULK_MAX_BACKOFF)
            if time.monotonic() + delay > deadline:
                raise error
            attempt += 1
            log.warning(f"Bulk write failed, retrying in {delay:.0f}s: {error}")
            await asyncio.sleep(delay)
