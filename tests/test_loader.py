from collections.abc import AsyncIterator
from hashlib import sha1
from pathlib import Path
from typing import Any

import httpx
import pytest

from yente import settings
from yente.data.loader import (
    ChecksumError,
    ResumableDownload,
    SourceChangedError,
    load_json_lines,
    split_json_lines,
)


async def _aiter(chunks: list[bytes]):
    for chunk in chunks:
        yield chunk


@pytest.mark.asyncio
async def test_split_json_lines_record_per_chunk() -> None:
    chunks = [b'{"a":1}\n', b'{"b":2}\n']
    out = [x async for x in split_json_lines(_aiter(chunks))]
    assert out == [{"a": 1}, {"b": 2}]


@pytest.mark.asyncio
async def test_split_json_lines_multiple_records_in_one_chunk() -> None:
    chunks = [b'{"a":1}\n{"b":2}\n{"c":3}\n']
    out = [x async for x in split_json_lines(_aiter(chunks))]
    assert out == [{"a": 1}, {"b": 2}, {"c": 3}]


@pytest.mark.asyncio
async def test_split_json_lines_record_split_across_chunks() -> None:
    chunks = [b'{"a":', b"1", b"}\n"]
    out = [x async for x in split_json_lines(_aiter(chunks))]
    assert out == [{"a": 1}]


@pytest.mark.asyncio
async def test_split_json_lines_trailing_record_without_newline() -> None:
    chunks = [b'{"a":1}\n{"b":2}']
    out = [x async for x in split_json_lines(_aiter(chunks))]
    assert out == [{"a": 1}, {"b": 2}]


@pytest.mark.asyncio
async def test_split_json_lines_skips_empty_lines() -> None:
    chunks = [b'\n\n{"a":1}\n\n{"b":2}\n\n']
    out = [x async for x in split_json_lines(_aiter(chunks))]
    assert out == [{"a": 1}, {"b": 2}]


@pytest.mark.asyncio
async def test_split_json_lines_empty_input() -> None:
    chunks: list[bytes] = []
    out = [x async for x in split_json_lines(_aiter(chunks))]
    assert out == []


@pytest.mark.asyncio
async def test_load_json_lines_file_branch_matching_checksum(
    httpx_mock: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(settings, "STREAM_LOAD", False)
    monkeypatch.setattr(settings, "DATA_PATH", tmp_path)

    url = "https://example.com/entities.ftm.json"
    content = b'{"a":1}\n{"b":2}\n'
    httpx_mock.add_response(200, url=url, content=content)

    lines = [
        x
        async for x in load_json_lines(
            url, "test-match", expected_checksum=sha1(content).hexdigest()
        )
    ]
    assert lines == [{"a": 1}, {"b": 2}]
    assert not (tmp_path / "test-match").exists()


@pytest.mark.asyncio
async def test_load_json_lines_file_branch_mismatched_checksum(
    httpx_mock: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(settings, "STREAM_LOAD", False)
    monkeypatch.setattr(settings, "DATA_PATH", tmp_path)

    url = "https://example.com/entities.ftm.json"
    content = b'{"a":1}\n{"b":2}\n'
    httpx_mock.add_response(200, url=url, content=content)

    with pytest.raises(ChecksumError):
        [
            x
            async for x in load_json_lines(
                url, "test-mismatch", expected_checksum="0" * 40
            )
        ]
    assert not (tmp_path / "test-mismatch").exists()


URL = "https://example.com/entities.ftm.json"
CONTENT = b"".join(b'{"id":%d}\n' % i for i in range(100))
# Falls in the middle of a line.
CUT = 333


class CutStream(httpx.AsyncByteStream):
    """A response body that ends with a connection error."""

    def __init__(self, content: bytes) -> None:
        self.content = content

    async def __aiter__(self) -> AsyncIterator[bytes]:
        if self.content:
            yield self.content
        raise httpx.RemoteProtocolError("peer closed connection")


@pytest.fixture
def no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ResumableDownload, "MAX_BACKOFF", 0.0)


async def _load_ids(checksum: str | None = None) -> list[int]:
    checksum = checksum or sha1(CONTENT).hexdigest()
    lines = load_json_lines(URL, "test-resume", expected_checksum=checksum)
    return [x["id"] async for x in lines]


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_backoff")
@pytest.mark.parametrize("stream_load", [True, False])
async def test_download_resumes_with_range(
    httpx_mock: Any,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    stream_load: bool,
) -> None:
    monkeypatch.setattr(settings, "STREAM_LOAD", stream_load)
    monkeypatch.setattr(settings, "DATA_PATH", tmp_path)
    httpx_mock.add_response(
        200, url=URL, headers={"ETag": '"v1"'}, stream=CutStream(CONTENT[:CUT])
    )
    # An error while reconnecting is no reason to give up either.
    httpx_mock.add_exception(httpx.ConnectError("no route to host"), url=URL)
    httpx_mock.add_response(503, url=URL)
    httpx_mock.add_response(
        206,
        url=URL,
        headers={"Content-Range": f"bytes {CUT}-{len(CONTENT) - 1}/{len(CONTENT)}"},
        content=CONTENT[CUT:],
    )
    assert await _load_ids() == list(range(100))
    last_request = httpx_mock.get_requests()[-1]
    assert last_request.headers["Range"] == f"bytes={CUT}-"
    assert last_request.headers["If-Range"] == '"v1"'


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_backoff")
async def test_download_resumes_without_range_support(httpx_mock: Any) -> None:
    httpx_mock.add_response(200, url=URL, stream=CutStream(CONTENT[:CUT]))
    httpx_mock.add_response(200, url=URL, content=CONTENT)
    assert await _load_ids() == list(range(100))
    assert "Range" not in httpx_mock.get_requests()[-1].headers


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_backoff")
@pytest.mark.parametrize("content", [CONTENT.replace(b"1", b"2"), CONTENT[:50]])
async def test_download_fails_if_source_changes(
    httpx_mock: Any, content: bytes
) -> None:
    httpx_mock.add_response(
        200, url=URL, headers={"ETag": '"v1"'}, stream=CutStream(CONTENT[:CUT])
    )
    httpx_mock.add_response(200, url=URL, headers={"ETag": '"v2"'}, content=content)
    with pytest.raises(SourceChangedError):
        await _load_ids()


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_backoff")
async def test_download_gives_up_without_progress(httpx_mock: Any) -> None:
    httpx_mock.add_exception(httpx.ConnectError("down"), url=URL, is_reusable=True)
    with pytest.raises(httpx.ConnectError):
        await _load_ids()
    assert len(httpx_mock.get_requests()) == ResumableDownload.MAX_FAILURES + 1


@pytest.mark.asyncio
async def test_download_does_not_retry_client_errors(httpx_mock: Any) -> None:
    httpx_mock.add_response(401, url=URL)
    with pytest.raises(httpx.HTTPStatusError):
        await _load_ids()
    assert len(httpx_mock.get_requests()) == 1
