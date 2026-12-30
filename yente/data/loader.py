import asyncio
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator
from hashlib import sha1
from pathlib import Path
from typing import (
    Any,
)

import aiofiles
import httpx
import orjson
import yaml

from yente import settings
from yente.data.util import get_url_local_path, httpx_session
from yente.logs import get_logger

log = get_logger(__name__)

READ_CHUNK_SIZE = 1024 * 1024


class ChecksumError(Exception):
    """Raised when the SHA1 checksum of a downloaded resource does not match the catalog."""

    def __init__(self, actual: str, expected: str, url: str = ""):
        super().__init__(
            f"Checksum mismatch for {url!r}: got {actual!r}, expected {expected!r}"
        )
        self.actual = actual
        self.expected = expected
        self.url = url


def raise_for_status_with_custom_error(resp: httpx.Response) -> None:
    # Putting this custom error message here is a bit hacky, but the alternative
    # would have been to put it in the manifest and pass it through all the way here.
    # This is the pragmatic solution for now.
    if (
        resp.status_code == 401
        and resp.request.url.host == "delivery.opensanctions.com"
    ):
        raise httpx.HTTPStatusError(
            "Failed to authenticate to delivery.opensanctions.com with delivery token. See https://yente.followthemoney.tech/delivery/ for more information.",
            request=resp.request,
            response=resp,
        )

    resp.raise_for_status()


async def load_yaml_url(url: str, auth_token: str | None = None) -> Any:
    if url.lower().endswith(".json"):
        return await load_json_url(url, auth_token=auth_token)
    path = get_url_local_path(url)
    if path is not None:
        async with aiofiles.open(path) as fh:
            data = await fh.read()
    else:
        async with httpx_session(auth_token=auth_token) as client:
            resp = await client.get(url)
            data = resp.text
    return yaml.safe_load(data)


async def load_json_url(url: str, auth_token: str | None = None) -> Any:
    path = get_url_local_path(url)
    if path is not None:
        async with aiofiles.open(path, "rb") as fh:
            data = await fh.read()
    else:
        async with httpx_session(auth_token=auth_token) as client:
            resp = await client.get(url)
            # We want to provide a custom error message for unauthorized for delivery.opensanctions.com
            raise_for_status_with_custom_error(resp)
            data = resp.content
    return orjson.loads(data)


class SourceChangedError(Exception):
    """Raised when the file behind a URL changes while its download is resumed."""


class ResumableDownload:
    """Iterate over the body of a URL, continuing after network errors.

    The consumer sees one uninterrupted byte stream: no byte is repeated or
    skipped when the connection is re-established. If the server gave the file a
    validator (ETag or Last-Modified), only the missing part is requested. If the
    server cannot do that, the file is fetched again and the part that was already
    consumed is dropped, after checking that it is still the same.
    """

    # Attempts in a row that yield no new data before giving up. With the backoff
    # below, that bridges an outage of about three minutes.
    MAX_FAILURES = 10
    MAX_BACKOFF = 30.0
    # Only the time between two chunks counts, not the whole download. Without a
    # read timeout, a connection that was dropped silently would block forever.
    TIMEOUT = httpx.Timeout(60.0)
    RETRY_STATUS = (408, 416, 429, 500, 502, 503, 504)

    def __init__(self, url: str, auth_token: str | None = None) -> None:
        self.url = url
        self.auth_token = auth_token
        self.offset = 0
        self._digest = sha1()
        self._validator: str | None = None
        self._complete = False

    @property
    def checksum(self) -> str:
        """SHA1 hex digest of the body, once it is fully consumed."""
        if not self._complete:
            raise RuntimeError("Checksum is not available until iteration completes")
        return self._digest.hexdigest()

    async def __aiter__(self) -> AsyncIterator[bytes]:
        failures = 0
        while True:
            start = self.offset
            try:
                async for chunk in self._read():
                    yield chunk
                self._complete = True
                return
            except httpx.TransportError as exc:
                error: httpx.HTTPError = exc
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code not in self.RETRY_STATUS:
                    raise
                if exc.response.status_code == 416:
                    self._validator = None
                error = exc
            failures = 1 if self.offset > start else failures + 1
            if failures > self.MAX_FAILURES:
                raise error
            delay = min(2.0 ** (failures - 1), self.MAX_BACKOFF)
            log.warning(
                f"Download interrupted: {error!r}, resuming in {delay:.0f}s",
                url=self.url,
                offset=self.offset,
                attempt=failures,
            )
            await asyncio.sleep(delay)

    async def _read(self) -> AsyncGenerator[bytes, None]:
        headers: dict[str, str] = {}
        if self.offset > 0 and self._validator is not None:
            headers["Range"] = f"bytes={self.offset}-"
            headers["If-Range"] = self._validator
            # Offsets refer to the plain file, not to a compressed rendering of it.
            headers["Accept-Encoding"] = "identity"
        async with (
            httpx_session(auth_token=self.auth_token) as client,
            client.stream(
                "GET", self.url, headers=headers, timeout=self.TIMEOUT
            ) as resp,
        ):
            # We want to provide a custom error message for unauthorized for delivery.opensanctions.com
            raise_for_status_with_custom_error(resp)
            skip = 0
            if resp.status_code == 206:
                content_range = resp.headers.get("Content-Range", "")
                if not content_range.startswith(f"bytes {self.offset}-"):
                    raise SourceChangedError(
                        f"Unexpected range for {self.url!r}: {content_range!r}"
                    )
            else:
                skip = self.offset
                self._validator = self._get_validator(resp)

            prefix = sha1()
            async for chunk in resp.aiter_bytes():
                if skip > 0:
                    prefix.update(chunk[:skip])
                    skip, chunk = max(0, skip - len(chunk)), chunk[skip:]
                    if skip == 0 and prefix.digest() != self._digest.digest():
                        raise SourceChangedError(f"{self.url!r} changed mid-download")
                if chunk:
                    self._digest.update(chunk)
                    self.offset += len(chunk)
                    yield chunk
            if skip > 0:
                raise SourceChangedError(f"{self.url!r} became shorter mid-download")

    @staticmethod
    def _get_validator(resp: httpx.Response) -> str | None:
        """The value for If-Range, or None if the response can't be resumed."""
        if resp.headers.get("Content-Encoding", "identity") != "identity":
            return None
        etag: str | None = resp.headers.get("ETag")
        # RFC 9110 does not allow weak validators in If-Range.
        if etag is not None and not etag.startswith("W/"):
            return etag
        last_modified: str | None = resp.headers.get("Last-Modified")
        return last_modified


async def fetch_url_to_path(url: str, path: Path, auth_token: str | None = None) -> str:
    """Download url to path, returning the SHA1 hex digest of the downloaded bytes."""
    download = ResumableDownload(url, auth_token=auth_token)
    async with aiofiles.open(path, "wb") as outfh:
        async for chunk in download:
            await outfh.write(chunk)
    return download.checksum


async def read_path_chunks(path: Path) -> AsyncGenerator[bytes, None]:
    # Reading line by line would cost a round trip to the aiofiles thread per line.
    async with aiofiles.open(path, "rb") as fh:
        while chunk := await fh.read(READ_CHUNK_SIZE):
            yield chunk


async def split_lines(chunks: AsyncIterable[bytes]) -> AsyncGenerator[bytes, None]:
    """Split byte chunks on newlines and yield each non-empty line."""
    pending: list[bytes] = []
    async for chunk in chunks:
        pending.append(chunk)
        if b"\n" not in chunk:
            continue
        lines = b"".join(pending).split(b"\n")
        pending = [lines.pop()]
        for line in lines:
            if line.strip():
                yield line
    tail = b"".join(pending)
    if tail.strip():
        yield tail


async def load_lines(
    url: str,
    base_name: str,
    auth_token: str | None = None,
    expected_checksum: str | None = None,
) -> AsyncGenerator[bytes, None]:
    """Yield the non-empty lines of a JSON lines file, without parsing them."""
    path = get_url_local_path(url)
    if path is not None:
        log.info("Reading local data", url=url, path=path.as_posix())
        async for line in split_lines(read_path_chunks(path)):
            yield line
        return

    actual_checksum: str
    if not settings.STREAM_LOAD:
        path = settings.DATA_PATH.joinpath(base_name)
        log.info("Fetching data", url=url, path=path.as_posix())
        try:
            actual_checksum = await fetch_url_to_path(url, path, auth_token=auth_token)
            async for line in split_lines(read_path_chunks(path)):
                yield line
        finally:
            path.unlink(missing_ok=True)
    else:
        log.info("Streaming data", url=url)
        download = ResumableDownload(url, auth_token=auth_token)
        async for line in split_lines(download):
            yield line
        actual_checksum = download.checksum

    if expected_checksum is not None and actual_checksum != expected_checksum:
        raise ChecksumError(actual=actual_checksum, expected=expected_checksum, url=url)
