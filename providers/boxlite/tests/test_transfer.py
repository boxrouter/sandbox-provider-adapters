import asyncio
import io
import json
import subprocess
import sys
import tarfile
from pathlib import Path

import httpx
import pytest
from sandbox_provider_spec.v1 import SpsError

from sps_provider_boxlite import BoxLiteProvider
from sps_provider_boxlite.metadata import name_for

BOX = "/v1/org-1/boxes/box-one"


def transfer_provider(handler):
    def route(request):
        if request.url.path == "/v1/me":
            return httpx.Response(200, json={"path_prefix": "org-1"})
        if request.url.path == BOX:
            assert request.method == "GET"
            return httpx.Response(200, json={"box_id": "box-one", "name": name_for("a" * 32, b"")})
        return handler(request)

    return BoxLiteProvider({"api_key": "offline"}, transport=httpx.MockTransport(route))


def packed(payload):
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        member = tarfile.TarInfo("test")
        member.size = len(payload)
        archive.addfile(member, io.BytesIO(payload))
    return output.getvalue()


async def pieces():
    yield b"first\0"
    yield b"second"


def test_files_write_stages_archive_before_atomic_replace():
    calls = []
    target = "/opt/boxlite.txt"

    def route(request):
        path = request.url.path
        if path == BOX + "/files":
            staged = request.url.params["path"]
            assert staged.startswith("/opt/.sps-upload-")
            assert request.url.params["overwrite"] == "false"
            assert int(request.headers["Content-Length"]) == len(request.content)
            with tarfile.open(fileobj=io.BytesIO(request.content)) as archive:
                member = archive.getmember("payload")
                assert archive.extractfile(member).read() == b"first\0second"
            calls.append(staged)
            return httpx.Response(204)
        if path == BOX + "/exec":
            assert json.loads(request.content)["command"] == "/usr/local/bin/python3"
            assert json.loads(request.content)["args"][-2:] == [calls[0], target]
            calls.append("replace")
            return httpx.Response(201, json={"execution_id": "exec-1"})
        assert path == BOX + "/executions/exec-1"
        return httpx.Response(200, json={"status": "completed", "exit_code": 0})

    async def scenario():
        adapter = transfer_provider(route)
        try:
            written = await adapter.files_write("box-one", target, pieces(), size=12)
            assert written.path == target and written.size == 12
            assert calls[-1] == "replace"
        finally:
            await adapter.aclose()

    asyncio.run(scenario())


@pytest.mark.parametrize("complete", [True, False])
def test_files_read_detects_archive_cut_after_file_payload(complete):
    payload = b"first\0second"
    archive = packed(payload)
    if not complete:
        archive = archive[: 512 + len(payload)]

    def route(request):
        assert request.url.path == BOX + "/files"
        return httpx.Response(200, content=archive)

    async def scenario():
        adapter = transfer_provider(route)
        try:
            file = await adapter.files_read("box-one", "/opt/boxlite.txt")
            assert file.size == len(payload)
            if complete:
                assert b"".join([chunk async for chunk in file.chunks]) == payload
            else:
                with pytest.raises(SpsError) as error:
                    _ = [chunk async for chunk in file.chunks]
                assert error.value.code == "provider_error"
        finally:
            await adapter.aclose()

    asyncio.run(scenario())


def test_large_upload_splits_across_caller_boundaries_and_commits_once(monkeypatch):
    monkeypatch.setattr("sps_provider_boxlite.transfer.UPLOAD_PART_BYTES", 5)
    target = "/opt/boxlite.txt"
    uploaded = []
    commands = []

    def route(request):
        path = request.url.path
        if path == BOX + "/files":
            with tarfile.open(fileobj=io.BytesIO(request.content)) as archive:
                entry = archive.getmember("payload")
                uploaded.append((request.url.params["path"], archive.extractfile(entry).read()))
            return httpx.Response(204)
        if path == BOX + "/exec":
            commands.append(json.loads(request.content)["args"][3:])
            return httpx.Response(201, json={"execution_id": str(len(commands))})
        assert path.startswith(BOX + "/executions/")
        return httpx.Response(200, json={"status": "completed", "exit_code": 0})

    async def scenario():
        adapter = transfer_provider(route)
        try:
            await adapter.files_write("box-one", target, pieces(), size=12)
        finally:
            await adapter.aclose()
        (stage,) = commands[0]
        assert uploaded == [
            (stage + "/0", b"first"),
            (stage + "/1", b"\0seco"),
            (stage + "/2", b"nd"),
        ]
        assert commands[1] == [stage, target, "3", "12"]
        assert len(commands) == 2

    asyncio.run(scenario())


@pytest.mark.parametrize("part_size", [100, 5], ids=["single", "multipart"])
@pytest.mark.parametrize("size", [15, 10], ids=["short", "long"])
def test_wrong_length_never_commits(monkeypatch, part_size, size):
    monkeypatch.setattr("sps_provider_boxlite.transfer.UPLOAD_PART_BYTES", part_size)
    uploaded = []
    command_sources = []

    def route(request):
        path = request.url.path
        if path == BOX + "/files":
            uploaded.append(request.url.params["path"].rsplit("/", 1)[-1])
            return httpx.Response(204)
        if path == BOX + "/exec":
            command_sources.append(json.loads(request.content)["args"][2])
            return httpx.Response(201, json={"execution_id": str(len(command_sources))})
        assert path.startswith(BOX + "/executions/")
        return httpx.Response(200, json={"status": "completed", "exit_code": 0})

    async def scenario():
        adapter = transfer_provider(route)
        try:
            with pytest.raises(SpsError) as error:
                await adapter.files_write("box-one", "/opt/boxlite.txt", pieces(), size=size)
            assert error.value.code == "invalid_request"
            assert error.value.outcome == "unknown"
        finally:
            await adapter.aclose()
        if part_size < size:
            assert uploaded == ["0", "1"]
            assert len(command_sources) == 2
            assert "mkdir" in command_sources[0]
            assert "rmtree" in command_sources[1]
        else:
            assert not uploaded
            assert len(command_sources) == 1
            assert "unlink" in command_sources[0]

    asyncio.run(scenario())


@pytest.mark.parametrize("part_size", [100, 5])
def test_file_write_to_directory_is_invalid_request(tmp_path, monkeypatch, part_size):
    monkeypatch.setattr("sps_provider_boxlite.transfer.UPLOAD_PART_BYTES", part_size)
    target = tmp_path / "existing"
    target.mkdir()
    native = []

    def route(request):
        path = request.url.path
        if path == BOX + "/files":
            destination = Path(request.url.params["path"])
            with tarfile.open(fileobj=io.BytesIO(request.content)) as archive:
                destination.write_bytes(archive.extractfile("payload").read())
            return httpx.Response(204)
        if path == BOX + "/exec":
            args = json.loads(request.content)["args"]
            result = subprocess.run([sys.executable, *args], check=False, capture_output=True)
            native.append(result.returncode)
            return httpx.Response(201, json={"execution_id": str(len(native) - 1)})
        return httpx.Response(
            200, json={"status": "completed", "exit_code": native[int(path.rsplit("/", 1)[-1])]}
        )

    async def scenario():
        adapter = transfer_provider(route)
        try:
            with pytest.raises(SpsError) as error:
                await adapter.files_write("box-one", str(target), pieces(), size=12)
            assert error.value.code == "invalid_request"
        finally:
            await adapter.aclose()
        assert list(tmp_path.iterdir()) == [target]

    asyncio.run(scenario())
