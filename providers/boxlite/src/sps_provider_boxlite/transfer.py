# SPDX-License-Identifier: PolyForm-Shield-1.0.0

from collections.abc import AsyncIterable, AsyncIterator
from posixpath import dirname, join
from uuid import uuid4

import httpx
from sandbox_provider_spec.v1 import FileInfo, FileStream, SpsError

from .cloud import Cloud, check_response
from .native import file_command

FILE_BYTES = 2**30
UPLOAD_PART_BYTES = 16 * 2**20
BLOCK = 512
CHUNK = 2**16
TRAILER = bytes(2 * BLOCK)


def _padding(size: int) -> int:
    return -size % BLOCK


def _octal(value: int, width: int) -> bytes:
    return f"{value:0{width - 1}o}".encode("ascii") + b"\0"


def _header(size: int) -> bytes:
    header = bytearray(BLOCK)
    header[:7] = b"payload"
    header[100:108] = _octal(0o644, 8)
    header[108:116] = header[116:124] = _octal(0, 8)
    header[124:136] = _octal(size, 12)
    header[136:148] = _octal(0, 12)
    header[148:156] = b" " * 8
    header[156:157] = b"0"
    header[257:265] = b"ustar\x0000"
    header[148:156] = f"{sum(header):06o}\0 ".encode("ascii")
    return bytes(header)


def _length_error(message: str) -> SpsError:
    return SpsError("invalid_request", message, outcome="unknown")


async def _upload_chunks(data: AsyncIterable[bytes], size: int) -> AsyncIterator[bytes]:
    yield _header(size)
    remaining = size
    async for chunk in data:
        if len(chunk) > remaining:
            raise _length_error("File body exceeds its declared length")
        remaining -= len(chunk)
        if chunk:
            yield chunk
    if remaining:
        raise _length_error("File body ended before its declared length")
    yield bytes(_padding(size)) + TRAILER


def _archive_error() -> SpsError:
    return SpsError("provider_error", "BoxLite returned an incomplete or invalid file archive")


class Archive:
    """Read one tar member with memory bounded by the HTTP chunk size."""

    def __init__(self, response: httpx.Response) -> None:
        self._response = response
        self._chunks = response.aiter_bytes(CHUNK)
        self._buffer = b""
        self._remaining = 0
        self._closed = False
        self.size = 0

    async def _take(self, maximum: int) -> bytes:
        if not self._buffer:
            self._buffer = await anext(self._chunks, b"")
        part, self._buffer = self._buffer[:maximum], self._buffer[maximum:]
        if not part:
            raise _archive_error()
        return part

    async def _read(self, size: int) -> bytes:
        data = bytearray()
        while len(data) < size:
            data.extend(await self._take(size - len(data)))
        return bytes(data)

    async def open(self) -> None:
        while True:
            header = await self._read(BLOCK)
            try:
                checksum = int(header[148:156].strip(b"\0 "), 8)
                size = int(header[124:136].strip(b"\0 "), 8)
            except ValueError:
                raise _archive_error() from None
            if checksum != sum(header[:148]) + sum(header[156:]) + 8 * 32 or size < 0:
                raise _archive_error()
            entry = header[156:157]
            if entry not in (b"L", b"x"):
                break
            if size > CHUNK:
                raise _archive_error()
            await self._read(size + _padding(size))
        if entry not in (b"\0", b"0"):
            raise SpsError("invalid_request", "Path does not refer to a regular file")
        if size > FILE_BYTES:
            raise SpsError("too_large", "BoxLite file limit is 1 GiB")
        self.size = self._remaining = size

    def __aiter__(self) -> "Archive":
        return self

    async def __anext__(self) -> bytes:
        if self._closed:
            raise StopAsyncIteration
        try:
            if self._remaining:
                chunk = await self._take(min(self._remaining, CHUNK))
                self._remaining -= len(chunk)
                return chunk
            trailer = await self._read(_padding(self.size) + len(TRAILER))
            if any(trailer) or any(self._buffer):
                raise _archive_error()
            async for chunk in self._chunks:
                if any(chunk):
                    raise _archive_error()
        except httpx.HTTPError:
            await self.aclose()
            raise _archive_error() from None
        except BaseException:
            await self.aclose()
            raise
        await self.aclose()
        raise StopAsyncIteration

    async def aclose(self) -> None:
        self._closed = True
        await self._response.aclose()


async def download(cloud: Cloud, box: str, path: str) -> FileStream:
    request = cloud.http.build_request("GET", box + "/files", params={"path": path})
    try:
        response = await cloud.http.send(request, stream=True)
    except httpx.HTTPError:
        raise SpsError("unavailable", "BoxLite file download could not start") from None
    archive = Archive(response)
    try:
        if not response.is_success:
            await response.aread()
            check_response(response)
        await archive.open()
    except httpx.HTTPError:
        await archive.aclose()
        raise _archive_error() from None
    except BaseException:
        await archive.aclose()
        raise
    return FileStream(size=archive.size, chunks=archive)


async def read_bytes(cloud: Cloud, box: str, path: str, maximum: int) -> bytes:
    file = await download(cloud, box, path)
    try:
        if file.size is None or file.size > maximum:
            raise SpsError("provider_error", "BoxLite returned an oversized guest file")
        data = bytearray()
        async for chunk in file.chunks:
            data.extend(chunk)
        return bytes(data)
    finally:
        await file.chunks.aclose()


# The runner extracts the upload into a staging file. Replacing the destination
# inside the same guest directory commits it only after the complete upload.
_REPLACE = """
import os
import sys
try:
    os.replace(sys.argv[1], sys.argv[2])
except IsADirectoryError:
    sys.exit(42)
"""
_REMOVE = "from pathlib import Path; import sys; Path(sys.argv[1]).unlink(missing_ok=True)"
_PREPARE_PARTS = (
    "from pathlib import Path; import sys; Path(sys.argv[1]).mkdir(mode=0o700, parents=True)"
)
_REMOVE_PARTS = "from shutil import rmtree; import sys; rmtree(sys.argv[1], ignore_errors=True)"
_ASSEMBLE = """
import os
from pathlib import Path
from shutil import copyfileobj, rmtree
import sys
stage, destination = map(Path, sys.argv[1:3])
count, size = map(int, sys.argv[3:])
assembled = stage / "assembled"
with assembled.open("xb") as output:
    for index in range(count):
        part = stage / str(index)
        with part.open("rb") as source:
            copyfileobj(source, output, 1024 * 1024)
        part.unlink()
    if output.tell() != size:
        raise ValueError("incomplete upload")
try:
    os.replace(assembled, destination)
except IsADirectoryError:
    sys.exit(42)
rmtree(stage)
"""


class UploadSource:
    """Split the caller's byte stream without buffering an entire upload part."""

    def __init__(self, data: AsyncIterable[bytes]) -> None:
        self._data = aiter(data)
        self._buffer = memoryview(b"")

    async def _fill(self) -> None:
        while not self._buffer:
            chunk = await anext(self._data, None)
            if chunk is None:
                return
            self._buffer = memoryview(chunk)

    async def take(self, size: int) -> AsyncIterator[bytes]:
        while size:
            await self._fill()
            if not self._buffer:
                raise _length_error("File body ended before its declared length")
            count = min(size, len(self._buffer), CHUNK)
            yield bytes(self._buffer[:count])
            self._buffer = self._buffer[count:]
            size -= count

    async def finish(self) -> None:
        await self._fill()
        if self._buffer:
            raise _length_error("File body exceeds its declared length")


async def _put(cloud: Cloud, box: str, staged: str, data: AsyncIterable[bytes], size: int) -> None:
    await cloud.request(
        "PUT",
        box + "/files",
        params={"path": staged, "overwrite": "false"},
        headers={
            "Content-Type": "application/x-tar",
            "Content-Length": str(BLOCK + size + _padding(size) + len(TRAILER)),
        },
        content=_upload_chunks(data, size),
    )


async def _upload_parts(
    cloud: Cloud, box: str, staged: str, path: str, data: AsyncIterable[bytes], size: int
) -> None:
    await file_command(cloud, box, _PREPARE_PARTS, staged)
    source = UploadSource(data)
    count = (size + UPLOAD_PART_BYTES - 1) // UPLOAD_PART_BYTES
    for index in range(count):
        part_size = min(size - index * UPLOAD_PART_BYTES, UPLOAD_PART_BYTES)
        await _put(cloud, box, f"{staged}/{index}", source.take(part_size), part_size)
    await source.finish()
    await file_command(cloud, box, _ASSEMBLE, staged, path, str(count), str(size), seconds=120)


async def upload(
    cloud: Cloud, box: str, path: str, data: AsyncIterable[bytes], size: int
) -> FileInfo:
    if not 0 <= size <= FILE_BYTES:
        raise SpsError("too_large", "BoxLite file limit is 1 GiB")
    if not path.startswith("/") or path.endswith("/") or "\0" in path:
        raise SpsError("invalid_request", "Expected an absolute guest file path")
    staged = join(dirname(path), ".sps-upload-" + uuid4().hex)
    split_upload = size > UPLOAD_PART_BYTES
    try:
        if split_upload:
            await _upload_parts(cloud, box, staged, path, data, size)
        else:
            await _put(cloud, box, staged, data, size)
            await file_command(cloud, box, _REPLACE, staged, path)
    except BaseException:
        try:
            await file_command(cloud, box, _REMOVE_PARTS if split_upload else _REMOVE, staged)
        except SpsError:
            # Preserve the initiating failure. The staging path is unique to this upload.
            pass
        raise
    return FileInfo(path, size)
