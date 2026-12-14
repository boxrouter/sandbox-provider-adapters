import asyncio
import io
import json
import subprocess
import sys
import tarfile
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.utils import format_datetime
from uuid import UUID

import httpx
import pytest
from sandbox_provider_spec.v1 import (
    CreateRequest,
    ProcessStartRequest,
    RunRequest,
    SpsError,
    to_json,
)

from sps_provider_boxlite import BoxLiteProvider
from sps_provider_boxlite.metadata import PATH, encode_metadata, name_for

BASE = "/v1/org-1/boxes"
BOX = BASE + "/box-one"
CREATED = "2026-12-09T03:00:00Z"
ENDED = "2026-12-09T03:00:15.125Z"
METADATA = encode_metadata({"kind": "agent"}, 300)
NAME = name_for("a" * 32, METADATA)


def box(box_id="box-one", *, status="running", name=NAME):
    return {
        "box_id": box_id,
        "status": status,
        "created_at": CREATED,
        "cpus": 2,
        "memory_mib": 4096,
        "name": name,
    }


def _file_response(data):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        member = tarfile.TarInfo("metadata")
        member.size = len(data)
        archive.addfile(member, io.BytesIO(data))
    return httpx.Response(200, content=buffer.getvalue())


@asynccontextmanager
async def provider(handler):
    def route(request):
        assert request.url.host == "api.boxlite.ai"
        assert request.headers["Authorization"] == "Bearer test-key"
        if request.url.path == "/v1/me":
            return httpx.Response(200, json={"path_prefix": "org-1"})
        return handler(request)

    adapter = BoxLiteProvider({"api_key": "test-key"}, transport=httpx.MockTransport(route))
    try:
        yield adapter
    finally:
        await adapter.aclose()


@pytest.fixture
def local_exec(tmp_path):
    """Run the actual guest supervisors with their private files under tmp_path."""
    executions = {}

    def handle(request):
        if request.url.path == BOX:
            return httpx.Response(200, json=box())
        if request.url.path == BOX + "/exec":
            args = json.loads(request.content)["args"]
            args = [arg.replace("/.sps-boxlite/", f"{tmp_path}/jobs/") for arg in args]
            result = subprocess.run([sys.executable, *args], check=False, cwd=tmp_path, timeout=5)
            execution = str(len(executions))
            executions[execution] = result.returncode
            return httpx.Response(201, json={"execution_id": execution})
        if request.url.path == BOX + "/files":
            path = request.url.params["path"].removeprefix("/.sps-boxlite/")
            return _file_response((tmp_path / "jobs" / path).read_bytes())
        assert request.url.path.startswith(BOX + "/executions/")
        code = executions[request.url.path.rsplit("/", 1)[1]]
        return httpx.Response(200, json={"status": "completed", "exit_code": code})

    return handle


@pytest.mark.skipif(sys.platform != "linux", reason="the Cloud guest runs on Linux")
@pytest.mark.parametrize("background", [False, True], ids=["run", "process_start"])
@pytest.mark.parametrize("same_name", [False, True], ids=["absolute", "same_name"])
def test_missing_cwd_is_not_found(tmp_path, local_exec, background, same_name):
    cwd = "work" if same_name else str(tmp_path / "missing")
    argv = ["work"] if same_name else ["bash", "-c", "true"]

    async def scenario():
        async with provider(local_exec) as adapter:
            with pytest.raises(SpsError) as error:
                if background:
                    await adapter.process_start("box-one", ProcessStartRequest(argv, cwd=cwd))
                else:
                    await adapter.run("box-one", RunRequest(argv, cwd=cwd))
            assert error.value.code == "not_found"
            assert error.value.outcome == "failed"
            jobs = tmp_path / "jobs"
            if background:
                jobs /= "processes"
            assert not list(jobs.glob("*"))

    asyncio.run(scenario())


@pytest.mark.skipif(sys.platform != "linux", reason="the Cloud guest runs on Linux")
@pytest.mark.parametrize("background", [False, True], ids=["run", "process_start"])
@pytest.mark.parametrize(
    "exit_code", [None, 127, 44], ids=["missing_program", "exit_127", "exit_44"]
)
def test_existing_cwd_preserves_command_status(tmp_path, local_exec, background, exit_code):
    work = tmp_path / "work"
    work.mkdir()
    argv = (
        ["work"]
        if exit_code is None
        else [
            sys.executable,
            "-c",
            f"from pathlib import Path; Path('ran').touch(); raise SystemExit({exit_code})",
        ]
    )

    async def scenario():
        async with provider(local_exec) as adapter:
            if background:
                job = await adapter.process_start(
                    "box-one", ProcessStartRequest(argv, cwd="work", env={"PATH": "."})
                )
                result = await adapter.process_output("box-one", job.id, wait_ms=3000)
                assert result.state == "exited"
            else:
                result = await adapter.run(
                    "box-one", RunRequest(argv, cwd="work", env={"PATH": "."})
                )
            assert result.exit_code == (127 if exit_code is None else exit_code)
            assert (work / "ran").exists() == (exit_code is not None)

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("resources", "cpu", "memory", "changed"),
    [
        ({}, 1, 2048, {"cpu_min": 1, "memory_min_mib": 2048}),
        (
            {"cpu_min": 0.1251, "memory_min_mib": 8192},
            0.25,
            8192,
            {"cpu_min": 0.1252, "memory_min_mib": 8192},
        ),
    ],
)
@pytest.mark.parametrize("lost_response", [None, "start", "replace"])
def test_create_replays_across_adapter_instances_and_detects_changed_body(
    resources, cpu, memory, changed, lost_response
):
    records = {}
    keys = []
    started = False
    files = {}
    published_name = None

    def native_box(status):
        return {**box(status=status, name=published_name), "cpus": cpu, "memory_mib": memory}

    def handle(request):
        nonlocal started, published_name
        if request.method == "POST" and request.url.path == BASE:
            key = request.headers["Idempotency-Key"]
            UUID(key)
            keys.append(key)
            body = json.loads(request.content)
            if key in records and body != records[key]:
                return httpx.Response(409, json={"code": "idempotency_request_mismatch"})
            assert (body["cpus"], body["memory_mib"]) == (cpu, memory)
            records[key] = body
            assert body["auto_stop"] == 0
            assert body["auto_resume"] is False
            assert "labels" not in body
            published_name = body["name"]
            return httpx.Response(201, json=native_box("configured"))
        if request.method == "POST" and request.url.path == BOX + "/start":
            assert UUID(request.headers["Idempotency-Key"]) != UUID(keys[0])
            assert not started
            started = True
            if lost_response == "start":
                raise httpx.ReadTimeout("start response lost")
            return httpx.Response(200, json=native_box("running"))
        if request.url.path == BOX + "/files":
            requested = request.url.params["path"]
            if request.method == "GET":
                return (
                    _file_response(files[requested]) if requested in files else httpx.Response(404)
                )
            with tarfile.open(fileobj=io.BytesIO(request.content)) as archive:
                files[requested] = archive.extractfile("payload").read()
            return httpx.Response(204)
        if request.url.path == BOX + "/exec":
            args = json.loads(request.content)["args"]
            if "unlink" in args[2]:
                assert args[-1].startswith("/.sps-upload-")
                files.pop(args[-1], None)
                return httpx.Response(201, json={"execution_id": "cleanup"})
            source, destination = args[-2:]
            assert destination not in files
            files[destination] = files.pop(source)
            if lost_response == "replace":
                raise httpx.ReadTimeout("metadata commit response lost")
            return httpx.Response(201, json={"execution_id": "replace"})
        if request.url.path in (BOX + "/executions/replace", BOX + "/executions/cleanup"):
            return httpx.Response(200, json={"status": "completed", "exit_code": 0})
        assert request.url.path == BOX and request.method == "GET"
        return httpx.Response(200, json=native_box("running" if started else "configured"))

    async def scenario():
        labels = {"kind": "agent"}
        for floors in (resources, dict(reversed(resources.items()))):
            async with provider(handle) as adapter:
                result = await adapter.create(
                    CreateRequest(labels=labels, resources=floors), idempotency_key="run-1"
                )
                assert (result.size.cpu, result.size.memory_mib) == (cpu, memory)
                assert result.id == "box-one"
                assert result.state == "running"
                assert result.labels == {"kind": "agent"}
        for different in (
            CreateRequest(labels=labels, resources=resources, lifetime_seconds=600),
            CreateRequest(labels=labels, resources=changed),
        ):
            async with provider(handle) as adapter:
                with pytest.raises(SpsError) as error:
                    await adapter.create(different, idempotency_key="run-1")
                assert error.value.code == "conflict"
        assert len(set(keys)) == 1
        assert len(records) == 1
        assert files == {PATH: encode_metadata(labels, 300, resources)}
        async with provider(handle) as adapter:
            assert (await adapter.get("box-one")).labels == {"kind": "agent"}

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("code", "resources"),
    [
        ("idempotency_in_progress", {}),
        ("other_conflict", {}),
        ("idempotency_request_mismatch", {}),
        ("idempotency_request_mismatch", {"cpu_min": 1}),
    ],
)
def test_create_conflict_does_not_retry(code, resources):
    attempts = []

    def handle(request):
        assert request.method == "POST" and request.url.path == BASE
        attempts.append(json.loads(request.content))
        return httpx.Response(409, json={"code": code})

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.create(
                    CreateRequest(resources=resources), idempotency_key="conflict-key"
                )
            assert error.value.code == "conflict"

    asyncio.run(scenario())
    assert len(attempts) == 1


def test_list_paginates_and_hides_unmanaged_boxes():
    pages = iter(
        [
            {"boxes": [box("native", name="unmanaged")], "next_page_token": "first"},
            {"boxes": [box("wanted")], "next_page_token": "second"},
        ]
    )
    requests = []

    def handle(request):
        if request.url.path == BASE + "/wanted/files":
            assert request.url.params["path"] == PATH
            return _file_response(METADATA)
        assert request.url.path == BASE
        requests.append(dict(request.url.params))
        return httpx.Response(200, json=next(pages))

    async def scenario():
        async with provider(handle) as adapter:
            page = await adapter.list(labels={"kind": "agent"}, limit=1)
            assert [row.id for row in page.sandboxes] == ["wanted"]
            assert page.next_cursor == "second"
        assert requests == [{"pageSize": "1"}, {"pageSize": "1", "pageToken": "first"}]

    asyncio.run(scenario())


async def unconsumed_file():
    pytest.fail("file data must not be consumed")
    yield b""


@pytest.mark.parametrize(
    "document", [box(name="unmanaged"), box("another-id")], ids=["unmanaged", "name-instead-of-id"]
)
@pytest.mark.parametrize(
    "operation",
    [
        lambda a: a.get("box-one"),
        lambda a: a.destroy("box-one"),
        lambda a: a.run("box-one", RunRequest(["true"])),
        lambda a: a.process_start("box-one", ProcessStartRequest(["true"])),
        lambda a: a.process_output("box-one", "a" * 32),
        lambda a: a.files_read("box-one", "/file"),
        lambda a: a.files_write("box-one", "/file", unconsumed_file(), size=0),
    ],
    ids=["get", "destroy", "run", "start", "output", "read", "write"],
)
def test_operations_require_a_managed_box_with_the_exact_id(document, operation):
    observed = []

    def handle(request):
        assert request.url.path == BOX
        observed.append(request.method)
        return httpx.Response(200, json=document)

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await operation(adapter)
            assert error.value.code == "not_found"
        assert observed == ["GET"]

    asyncio.run(scenario())


def test_create_refuses_an_unconfirmed_name_without_deleting():
    observed = []

    def handle(request):
        observed.append((request.method, request.url.path))
        return httpx.Response(201, json=box(name="unconfirmed"))

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.create(CreateRequest(), idempotency_key="run-1")
            assert error.value.code == "unavailable"
        assert observed == [("POST", BASE)]

    asyncio.run(scenario())


def test_replayed_create_for_deleted_box_does_not_restart_it():
    observed = []

    def handle(request):
        observed.append((request.method, request.url.path))
        if request.method == "POST":
            return httpx.Response(
                201, json=box(status="configured", name=json.loads(request.content)["name"])
            )
        return httpx.Response(404)

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.create(CreateRequest(), idempotency_key="replayed")
            assert error.value.code == "not_found"
        assert observed == [("POST", BASE), ("GET", BOX)]

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "status", ["paused", "stopped", "stopping", "failed", "unknown", "configured"]
)
def test_create_requires_a_running_box_even_after_a_replayed_start(status):
    name = None
    calls = []

    def handle(request):
        nonlocal name
        calls.append((request.method, request.url.path))
        if request.url.path == BASE:
            name = json.loads(request.content)["name"]
            return httpx.Response(201, json=box(name=name))
        if request.url.path == BOX + "/start":
            # A replayed start response can describe a previous state.
            return httpx.Response(200, json=box(name=name))
        assert request.url.path == BOX and request.method == "GET"
        return httpx.Response(200, json=box(status=status, name=name))

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.create(CreateRequest(), idempotency_key="not-ready")
            assert error.value.code == "unavailable"
            assert error.value.outcome == "unknown"

    asyncio.run(scenario())
    expected = [("POST", BASE), ("GET", BOX)]
    if status == "configured":
        expected += [("POST", BOX + "/start"), ("GET", BOX)]
    assert calls == expected


def test_create_does_not_replace_inconsistent_metadata_or_delete_the_box():
    name = None

    def handle(request):
        nonlocal name
        if request.url.path == BASE:
            name = json.loads(request.content)["name"]
            return httpx.Response(201, json=box(name=name))
        assert request.method == "GET"
        if request.url.path == BOX:
            return httpx.Response(200, json=box(name=name))
        assert request.url.path == BOX + "/files"
        return _file_response(b"unrelated contents")

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.create(CreateRequest(), idempotency_key="same-key")
            assert error.value.code == "provider_error"

    asyncio.run(scenario())


def test_unconfirmed_metadata_write_can_be_retried_across_instances():
    name = None
    keys = []
    uploads = 0

    def handle(request):
        nonlocal name, uploads
        if request.url.path == BASE:
            keys.append(request.headers["Idempotency-Key"])
            name = json.loads(request.content)["name"]
            return httpx.Response(201, json=box(name=name))
        if request.url.path == BOX and request.method == "GET":
            return httpx.Response(200, json=box(name=name))
        if request.url.path == BOX + "/files":
            if request.method == "GET":
                return httpx.Response(404)
            uploads += 1
            if uploads == 1:
                raise httpx.ReadTimeout("upload interrupted")
            return httpx.Response(204)
        if request.url.path == BOX + "/exec":
            return httpx.Response(201, json={"execution_id": "file-op"})
        assert request.url.path == BOX + "/executions/file-op"
        return httpx.Response(200, json={"status": "completed", "exit_code": 0})

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.create(CreateRequest(), idempotency_key="same-key")
            assert error.value.outcome == "unknown"
        async with provider(handle) as adapter:
            result = await adapter.create(CreateRequest(), idempotency_key="same-key")
            assert (result.id, result.state) == ("box-one", "running")

    asyncio.run(scenario())
    assert len(keys) == 2 and keys[0] == keys[1]
    assert uploads == 2


@pytest.mark.parametrize("usage_status", [200, 404])
def test_destroy_distinguishes_missing_box_from_archived_box_without_delete(usage_status):
    observed = []

    def handle(request):
        observed.append((request.method, request.url.path))
        if request.url.path == BOX:
            return httpx.Response(404)
        assert request.url.path == BOX + "/usage"
        return httpx.Response(usage_status, json={"periods": []})

    async def scenario():
        async with provider(handle) as adapter:
            if usage_status == 404:
                with pytest.raises(SpsError) as error:
                    await adapter.destroy("box-one")
                assert error.value.code == "not_found"
            else:
                assert (await adapter.destroy("box-one")).state == "destroyed"
        assert observed == [("GET", BOX), ("GET", BOX + "/usage")]

    asyncio.run(scenario())


COMPUTE = {
    "start_at": CREATED,
    "end_at": ENDED,
    "cpu": 0.125,
    "memory_gib": 0.5,
    "disk_gib": 10,
}
DISK = {
    "start_at": ENDED,
    "end_at": "2026-12-09T03:00:20Z",
    "cpu": 0,
    "memory_gib": 0,
    "disk_gib": 10,
}


@pytest.mark.parametrize("status", ["running", "stopped"])
def test_existing_box_with_old_usage_keeps_accruing(status):
    def handle(request):
        if request.url.path == BOX:
            return httpx.Response(200, json=box(status=status))
        assert request.url.path == BOX + "/usage"
        return httpx.Response(
            200,
            headers={"Date": "Wed, 09 Dec 2026 04:00:00 GMT"},
            json={
                "periods": [COMPUTE, DISK],
                "deleted_at": ENDED,
                "final": True,
                "usage_through": "2026-12-09T03:01:00Z",
            },
        )

    async def scenario():
        async with provider(handle) as adapter:
            cost = await adapter.cost("box-one")
        assert cost.status == "accruing"
        assert cost.source == "usage"
        assert cost.total_usd is None
        assert cost.as_of == datetime(2026, 12, 9, 3, 0, 20, tzinfo=UTC)
        assert [line.quantity for line in cost.lines] == [
            Decimal("1.890625"),
            Decimal("7.5625"),
            Decimal("151.25"),
            Decimal("48.75"),
        ]
        assert all(line.amount_usd is None for line in cost.lines)

    asyncio.run(scenario())


def test_missing_box_settles_600_seconds_after_latest_period_across_instances():
    latest = datetime.fromisoformat(DISK["end_at"])
    reads = []

    def handle(request):
        assert request.method == "GET"
        reads.append(request.url.path)
        if request.url.path == BOX:
            return httpx.Response(404)
        assert request.url.path == BOX + "/usage"
        return httpx.Response(
            200, headers={"Date": format_datetime(now, usegmt=True)}, json={"periods": periods}
        )

    async def scenario():
        nonlocal now, periods
        # The last disk period arrives after the first read of the stopped Box's usage.
        async with provider(handle) as adapter:
            first = await adapter.cost("box-one")
            assert first.status == "accruing" and len(first.lines) == 3
        periods = [COMPUTE, DISK]
        snapshots = []
        for seconds, expected in ((599, "accruing"), (600, "final"), (601, "final")):
            now = latest + timedelta(seconds=seconds)
            async with provider(handle) as adapter:
                cost = await adapter.cost("box-one", created_at=datetime.fromisoformat(CREATED))
            assert cost.status == expected
            assert cost.as_of == latest
            assert cost.total_usd is None and cost.source == "usage"
            assert len(cost.lines) == 4 and cost.lines[-1].quantity == Decimal("48.75")
            if expected == "final":
                snapshots.append(to_json(cost))
        assert snapshots[0] == snapshots[1]

    now = latest + timedelta(seconds=30)
    periods = [COMPUTE]
    asyncio.run(scenario())
    assert reads == [BOX, BOX + "/usage"] * 4


@pytest.mark.parametrize("status,code", [(403, "forbidden"), (503, "unavailable")])
def test_cost_does_not_treat_lookup_errors_as_deletion(status, code):
    def handle(request):
        assert request.url.path == BOX
        return httpx.Response(status)

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.cost("box-one")
            assert error.value.code == code

    asyncio.run(scenario())


@pytest.mark.parametrize("date", ["invalid", "Wed, 09 Dec 2026 03:11:00"])
def test_missing_box_rejects_invalid_usage_date(date):
    def handle(request):
        if request.url.path == BOX:
            return httpx.Response(404)
        return httpx.Response(200, headers={"Date": date}, json={"periods": [COMPUTE]})

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.cost("box-one")
            assert error.value.code == "provider_error"

    asyncio.run(scenario())


def test_missing_date_uses_utc_only_for_settlement(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz):
            assert tz == UTC
            return datetime.fromisoformat(ENDED) + timedelta(seconds=600)

    monkeypatch.setattr("sps_provider_boxlite.usage.datetime", Clock)

    def handle(request):
        if request.url.path == BOX:
            return httpx.Response(404)
        return httpx.Response(200, json={"periods": [COMPUTE]})

    async def scenario():
        async with provider(handle) as adapter:
            cost = await adapter.cost("box-one")
            assert cost.status == "final"
            assert cost.as_of == datetime.fromisoformat(ENDED)
            assert cost.lines[0].quantity == Decimal("1.890625")

    asyncio.run(scenario())


def test_cost_unknown_id_has_no_usage():
    async def scenario():
        async with provider(lambda request: httpx.Response(404)) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.cost("box-one")
            assert error.value.code == "not_found"

    asyncio.run(scenario())


def test_empty_usage_uses_cloud_creation_time():
    def handle(request):
        if request.url.path == BOX + "/usage":
            return httpx.Response(200, json={"periods": []})
        assert request.url.path == BOX
        return httpx.Response(200, json=box())

    async def scenario():
        async with provider(handle) as adapter:
            result = await adapter.cost("box-one", created_at=datetime(2026, 1, 1, tzinfo=UTC))
        assert result.status == "accruing"
        assert result.as_of == datetime.fromisoformat(CREATED)
        assert result.lines == ()

    asyncio.run(scenario())


def test_empty_usage_for_missing_box_does_not_use_caller_clock():
    def handle(request):
        if request.url.path == BOX + "/usage":
            return httpx.Response(200, json={"periods": []})
        assert request.url.path == BOX
        return httpx.Response(404)

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.cost("box-one", created_at=datetime(2026, 1, 1, tzinfo=UTC))
            assert error.value.code == "unavailable"

    asyncio.run(scenario())


def test_usage_rate_limit_preserves_retry_delay_without_upstream_body():
    def handle(request):
        if request.url.path == BOX:
            return httpx.Response(404)
        assert request.url.path == BOX + "/usage"
        return httpx.Response(429, headers={"Retry-After": "42"}, json={"message": "sensitive"})

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.cost("box-one")
            assert error.value.code == "rate_limited"
            assert error.value.retry_after_seconds == 42
            assert "sensitive" not in str(error.value)

    asyncio.run(scenario())


def test_metadata_scan_only_reports_existing_old_running_candidates(capsys):
    from pathlib import Path
    from runpy import run_path

    scan = run_path(str(Path(__file__).parents[1] / "scripts/check_metadata.py"))["check_metadata"]
    pages = []

    def handle(request):
        assert request.method == "GET"
        path = request.url.path
        if path == BASE:
            pages.append(request.url.params.get("pageToken"))
            if len(pages) == 1:
                return httpx.Response(
                    200,
                    json={
                        "boxes": [
                            box("unmanaged", name="user"),
                            box("stopped", status="stopped"),
                            {**box("new"), "created_at": "2026-12-09T03:01:00Z"},
                            box("good"),
                        ],
                        "next_page_token": "second",
                    },
                )
            return httpx.Response(
                200, json={"boxes": [box("missing"), box("gone"), box("invalid")]}
            )
        if path == BASE + "/good/files":
            return _file_response(METADATA)
        if path == BASE + "/invalid/files":
            return _file_response(b"mismatch")
        if path in (BASE + "/missing/files", BASE + "/gone/files", BASE + "/gone"):
            return httpx.Response(404)
        assert path in (BASE + "/missing", BASE + "/invalid")
        return httpx.Response(200, json=box(path.split("/")[-1]))

    async def scenario():
        async with provider(handle) as adapter:
            await scan(adapter._cloud, datetime.fromisoformat(ENDED))

    asyncio.run(scenario())
    assert pages == [None, "second"]
    assert [json.loads(line) for line in capsys.readouterr().out.splitlines()] == [
        {"box_id": "missing", "created_at": CREATED, "metadata_read_error": "not_found"},
        {"box_id": "invalid", "created_at": CREATED, "metadata_read_error": "provider_error"},
    ]
