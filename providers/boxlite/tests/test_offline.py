import asyncio
import io
import json
import tarfile
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

import httpx
import pytest
from sandbox_provider_spec.v1 import CreateRequest, SpsError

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


def test_create_replays_across_adapter_instances_and_detects_changed_body():
    records = {}
    keys = []
    started = False
    files = {}
    published_name = None

    def handle(request):
        nonlocal started, published_name
        if request.method == "POST" and request.url.path == BASE:
            key = request.headers["Idempotency-Key"]
            UUID(key)
            keys.append(key)
            body = json.loads(request.content)
            if key in records and body != records[key]:
                return httpx.Response(409, json={"code": "idempotency_request_mismatch"})
            records[key] = body
            assert body["auto_stop"] == 0
            assert body["auto_resume"] is False
            assert "labels" not in body
            published_name = body["name"]
            return httpx.Response(201, json=box(status="configured", name=published_name))
        if request.method == "POST" and request.url.path == BOX + "/start":
            assert UUID(request.headers["Idempotency-Key"]) != UUID(keys[0])
            assert not started
            started = True
            return httpx.Response(200, json=box(name=published_name))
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
            source, destination = json.loads(request.content)["args"][-2:]
            files[destination] = files.pop(source)
            return httpx.Response(201, json={"execution_id": "replace"})
        if request.url.path == BOX + "/executions/replace":
            return httpx.Response(200, json={"status": "completed", "exit_code": 0})
        assert request.url.path == BOX and request.method == "GET"
        return httpx.Response(
            200, json=box(status="running" if started else "configured", name=published_name)
        )

    async def scenario():
        for _ in range(2):
            async with provider(handle) as adapter:
                result = await adapter.create(
                    CreateRequest(labels={"kind": "agent"}), idempotency_key="run-1"
                )
                assert result.id == "box-one"
                assert result.state == "running"
                assert result.labels == {"kind": "agent"}
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.create(CreateRequest(lifetime_seconds=600), idempotency_key="run-1")
            assert error.value.code == "conflict"
        assert len(set(keys)) == 1
        assert len(records) == 1
        assert files == {PATH: METADATA}
        async with provider(handle) as adapter:
            assert (await adapter.get("box-one")).labels == {"kind": "agent"}

    asyncio.run(scenario())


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


def test_destroy_never_removes_cloud_boxes_outside_the_adapter():
    observed = []

    def handle(request):
        observed.append(request.method)
        return httpx.Response(200, json=box(name="unmanaged"))

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.destroy("box-one")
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
            replay = await adapter.create(CreateRequest(), idempotency_key="replayed")
        assert replay.id == "box-one"
        assert replay.state == "destroyed"
        assert observed == [("POST", BASE), ("GET", BOX)]

    asyncio.run(scenario())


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


@pytest.mark.parametrize(
    "extra_fields",
    [
        {},
        {"deleted_at": ENDED, "final": True, "usage_through": "2026-12-09T03:01:00Z"},
    ],
)
def test_cost_uses_archived_usage_without_deciding_settlement(extra_fields):
    def handle(request):
        assert request.url.path == BOX + "/usage"
        return httpx.Response(
            200,
            json={
                **extra_fields,
                "periods": [
                    {
                        "start_at": CREATED,
                        "end_at": ENDED,
                        "cpu": 0.125,
                        "memory_gib": 0.5,
                        "disk_gib": 10,
                    },
                    {
                        "start_at": ENDED,
                        "end_at": "2026-12-09T03:00:20Z",
                        "cpu": 0,
                        "memory_gib": 0,
                        "disk_gib": 10,
                    },
                ],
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
        return httpx.Response(429, headers={"Retry-After": "42"}, json={"message": "sensitive"})

    async def scenario():
        async with provider(handle) as adapter:
            with pytest.raises(SpsError) as error:
                await adapter.cost("box-one")
            assert error.value.code == "rate_limited"
            assert error.value.retry_after_seconds == 42
            assert "sensitive" not in str(error.value)

    asyncio.run(scenario())
