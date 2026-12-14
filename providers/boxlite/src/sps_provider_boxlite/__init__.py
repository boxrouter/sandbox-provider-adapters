# SPDX-License-Identifier: PolyForm-Shield-1.0.0

from collections.abc import AsyncIterable, Mapping
from datetime import datetime
from decimal import Decimal
from math import ceil, isfinite
from typing import Any
from uuid import NAMESPACE_URL, uuid5

import httpx
from sandbox_provider_spec.v1 import (
    Cost,
    CreateRequest,
    DestroyResult,
    Discovery,
    FileInfo,
    FileStream,
    Image,
    Limits,
    OutputPage,
    Price,
    Process,
    ProcessStartRequest,
    Provider,
    ProviderInfo,
    RunRequest,
    RunResult,
    Sandbox,
    SandboxClass,
    SandboxPage,
    Size,
    SpsError,
)

from .cloud import Cloud, response_document, timestamp
from .commands import OUTPUT_BYTES, RUN_TIMEOUT_MS, run
from .metadata import encode_metadata, metadata_digest, name_for, provision_metadata, read_labels
from .processes import RETAINED_BYTES, RETENTION_SECONDS, WAIT_MS
from .processes import output as process_page
from .processes import start as start_process
from .transfer import FILE_BYTES, download, upload
from .usage import COST_FINAL_WITHIN_SECONDS, usage_cost

IMAGE = "python:3.12-slim"
CPU_STEP = 0.125
MIN_CPU, MAX_CPU = CPU_STEP, 16
MIN_MEMORY_MIB, MAX_MEMORY_MIB = 128, 32768
DEFAULT_CPU, DEFAULT_MEMORY_MIB = 1, 2048
MAX_LIFETIME_SECONDS = 86_400


def _replay_key(operation: str, key: str) -> str:
    # SPS keys are opaque, while BoxLite Cloud accepts UUIDs only.
    return str(uuid5(NAMESPACE_URL, f"sps.boxlite.ai/{operation}/{key}"))


def _allocation(resources: Mapping[str, object]) -> tuple[int | float, int]:
    if not resources:
        return DEFAULT_CPU, DEFAULT_MEMORY_MIB
    if resources.keys() - {"cpu_min", "memory_min_mib"}:
        raise SpsError("unsupported", "BoxLite accepts CPU and memory floors")

    # The SPS matcher uses the low end of an unrequested dimension of a range.
    cpu = resources.get("cpu_min", MIN_CPU)
    memory = resources.get("memory_min_mib", MIN_MEMORY_MIB)
    if (
        isinstance(cpu, bool)
        or not isinstance(cpu, (int, float))
        or (isinstance(cpu, float) and not isfinite(cpu))
        or cpu <= 0
    ):
        raise SpsError("invalid_request", "cpu_min must be a positive finite number")
    if isinstance(memory, bool) or not isinstance(memory, int) or memory <= 0:
        raise SpsError("invalid_request", "memory_min_mib must be a positive integer")
    if cpu > MAX_CPU or memory > MAX_MEMORY_MIB:
        raise SpsError("unsupported", "Requested size exceeds the BoxLite class limits")

    cores = ceil(cpu / CPU_STEP) * CPU_STEP
    return int(cores) if cores.is_integer() else cores, max(memory, MIN_MEMORY_MIB)


def _create_body(request: CreateRequest) -> dict[str, Any]:
    if request.sandbox_class not in (None, "default"):
        raise SpsError("unsupported", "Unknown BoxLite sandbox class")
    if request.image not in (None, "provider_default", IMAGE) or request.snapshot is not None:
        raise SpsError("unsupported", "BoxLite offers its default image")
    if (
        request.requirements
        or request.preferences is not None
        or request.registry_credentials is not None
        or request.prepaid_hold is not None
        or request.build_context_id is not None
        or request.env_from_secrets
        or request.router_volume is not None
    ):
        raise SpsError("unsupported", "The BoxLite class cannot serve these requirements")
    cpu, memory = _allocation(request.resources)
    lifetime = request.lifetime_seconds if request.lifetime_seconds is not None else 300
    if request.at_end != "destroyed" or not 0 < lifetime <= MAX_LIFETIME_SECONDS:
        raise SpsError("unsupported", "Unsupported BoxLite lifetime")
    return {
        "image": IMAGE,
        "cpus": cpu,
        "memory_mib": memory,
        "env": dict(request.env),
        # BoxRouter owns the absolute lease. An idle timer can end a running process early.
        "auto_stop": 0,
        "auto_resume": False,
    }


def _managed_digest(document: Mapping[str, Any], sandbox_id: str) -> str:
    # Cloud accepts a name in place of an ID. SPS operations must target the exact ID.
    digest = metadata_digest(document)
    if digest is None or document.get("box_id") != sandbox_id:
        raise SpsError("not_found", "BoxLite sandbox does not exist")
    return digest


def _sandbox(document: dict[str, Any], labels: Mapping[str, str]) -> Sandbox:
    created_at = timestamp(document["created_at"])
    state = document["status"] if document["status"] in ("running", "paused") else "stopped"
    return Sandbox(
        id=document["box_id"],
        sandbox_class="default",
        state=state,
        size=Size(float(document["cpus"]), document["memory_mib"]),
        region=None,
        image=IMAGE,
        labels=labels,
        created_at=created_at,
        # Only the router knows the lease deadline that it persisted. Cloud's creation timestamp
        # can precede the time the first successful create returned by a full cold start.
        ends_at=None,
        at_end=None,
    )


class BoxLiteProvider(Provider):
    """SPS adaptor for the BoxLite Cloud control plane."""

    def __init__(
        self, credentials: Mapping[str, str], *, transport: httpx.AsyncBaseTransport | None = None
    ) -> None:
        super().__init__(credentials)
        self._cloud = Cloud(self.credentials["api_key"], transport)

    async def aclose(self) -> None:
        await self._cloud.http.aclose()

    async def discovery(self) -> Discovery:
        await self._cloud.boxes()
        return Discovery(
            spec_version="1.1",
            provider=ProviderInfo("boxlite", "BoxLite Cloud", "https://docs.boxlite.ai"),
            limits=Limits(
                FILE_BYTES,
                RUN_TIMEOUT_MS,
                OUTPUT_BYTES,
                WAIT_MS,
                RETAINED_BYTES,
                RETENTION_SECONDS,
                100,
                cost_final_within_seconds=COST_FINAL_WITHIN_SECONDS,
            ),
            classes=(
                SandboxClass(
                    id="default",
                    name="Linux microVM",
                    ready=False,
                    resources={
                        "sizes": [
                            {
                                "cpu": [MIN_CPU, MAX_CPU],
                                "memory_mib": [MIN_MEMORY_MIB, MAX_MEMORY_MIB],
                            }
                        ],
                        "default_size": {"cpu": DEFAULT_CPU, "memory_mib": DEFAULT_MEMORY_MIB},
                        # API keys cannot read plan entitlements from Cloud's /me.
                        "needs": {"sizes": ["above_payg_size", "above_starter_size"]},
                        "unmet_limits": {
                            "sizes": {
                                "above_payg_size": {"cpu": 1, "memory_mib": 2048},
                                "above_starter_size": {"cpu": 2, "memory_mib": 4096},
                            }
                        },
                        "max_lifetime_seconds": MAX_LIFETIME_SECONDS,
                        "default_user": "root",
                    },
                    lifetime_enforced_by="router",
                    lifetime_timer={
                        "enforced_by": "router",
                        "at_end": "destroyed",
                        "counts_paused_time": True,
                    },
                    images=(Image(IMAGE, True, "Debian with bash and Python 3"),),
                    prices=(
                        Price("cpu", Decimal("0.000014"), "vcpu_second", "allocated"),
                        Price("memory", Decimal("0.000004"), "gib_second", "allocated"),
                        Price(
                            "disk",
                            Decimal("0.00000005"),
                            "gib_second",
                            "allocated",
                            states=("running", "stopped"),
                        ),
                    ),
                ),
            ),
        )

    async def create(self, request: CreateRequest, *, idempotency_key: str) -> Sandbox:
        create_key = _replay_key("create", idempotency_key)
        body = _create_body(request)
        metadata = encode_metadata(request.labels, request.lifetime_seconds, request.resources)
        name = name_for(create_key, metadata)
        body["name"] = name
        boxes = await self._cloud.boxes()
        document = await self._cloud.document(
            "POST", boxes, json=body, headers={"Idempotency-Key": create_key}
        )
        sandbox_id = document["box_id"]
        if document.get("name") != name:
            raise SpsError(
                "unavailable", "BoxLite Cloud did not confirm the sandbox name", outcome="unknown"
            )
        path = await self._cloud.box(sandbox_id)
        current = await self._created_box(path, sandbox_id, name)
        if current["status"] == "configured":
            try:
                await self._cloud.request(
                    "POST",
                    path + "/start",
                    headers={"Idempotency-Key": _replay_key("start", idempotency_key)},
                )
            except SpsError as error:
                if error.outcome != "unknown":
                    raise
            # A replayed start can describe an earlier state, or its reply can be lost.
            current = await self._created_box(path, sandbox_id, name)
        if current["status"] != "running":
            raise SpsError("unavailable", "BoxLite sandbox is not running", outcome="unknown")

        # The same POST can replay a previously delivered Box. Never delete it on failure.
        await provision_metadata(self._cloud, path, metadata)
        return _sandbox(current, dict(request.labels))

    async def _created_box(self, path: str, sandbox_id: str, name: str) -> dict[str, Any]:
        current = await self._cloud.document("GET", path)
        if current.get("name") != name or current.get("box_id") != sandbox_id:
            raise SpsError("not_found", "BoxLite sandbox identity changed")
        return current

    async def _managed_path(self, sandbox_id: str) -> str:
        path = await self._cloud.box(sandbox_id)
        _managed_digest(await self._cloud.document("GET", path), sandbox_id)
        return path

    async def get(self, sandbox_id: str) -> Sandbox:
        path = await self._cloud.box(sandbox_id)
        document = await self._cloud.document("GET", path)
        digest = _managed_digest(document, sandbox_id)
        return _sandbox(document, await read_labels(self._cloud, path, digest))

    async def list(
        self,
        *,
        labels: Mapping[str, str] | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> SandboxPage:
        if not 1 <= limit <= 100:
            raise SpsError("invalid_request", "BoxLite list limit must be between 1 and 100")
        boxes = await self._cloud.boxes()
        rows = []
        required = labels or {}
        seen = {cursor}
        while True:
            params: dict[str, int | str] = {"pageSize": limit - len(rows)}
            if cursor is not None:
                params["pageToken"] = cursor
            page = await self._cloud.document("GET", boxes, params=params)
            for document in page["boxes"]:
                digest = metadata_digest(document)
                if digest is None:
                    continue
                path = await self._cloud.box(document["box_id"])
                try:
                    labels_of_box = await read_labels(self._cloud, path, digest)
                except SpsError as error:
                    if error.code != "not_found":
                        raise
                    # The Box can end or its initial metadata can still be in flight.
                    continue
                if all(labels_of_box.get(key) == value for key, value in required.items()):
                    rows.append(_sandbox(document, labels_of_box))
            next_cursor = page.get("next_page_token")
            if not next_cursor or len(rows) >= limit:
                return SandboxPage(rows, next_cursor)
            if next_cursor in seen:
                raise SpsError("provider_error", "BoxLite Cloud repeated a list cursor")
            seen.add(next_cursor)
            cursor = next_cursor

    async def destroy(self, sandbox_id: str) -> DestroyResult:
        path = await self._cloud.box(sandbox_id)
        try:
            document = await self._cloud.document("GET", path)
        except SpsError as error:
            if error.code != "not_found":
                raise
            # Only the ID-scoped Cloud usage record can establish that a missing
            # Box existed. Do not send DELETE to an unresolved ID or name.
            await self._cloud.document("GET", path + "/usage")
            return DestroyResult(sandbox_id, "destroyed")
        _managed_digest(document, sandbox_id)
        await self._cloud.request(
            "DELETE",
            path,
            params={"force": "true"},
            headers={"Idempotency-Key": _replay_key("destroy", sandbox_id)},
            allow=(404,),
        )
        return DestroyResult(sandbox_id, "destroyed")

    async def cost(self, sandbox_id: str, *, created_at: datetime | None = None) -> Cost:
        path = await self._cloud.box(sandbox_id)
        # Check existence first so a deletion during the two reads cannot finalize
        # a usage snapshot taken before deletion.
        try:
            box = await self._cloud.document("GET", path)
        except SpsError as error:
            if error.code != "not_found":
                raise
            box = None
        if box is not None:
            _managed_digest(box, sandbox_id)

        response = await self._cloud.request("GET", path + "/usage")
        return usage_cost(
            sandbox_id,
            response_document(response),
            box=box,
            response_date=response.headers.get("Date"),
        )

    async def run(self, sandbox_id: str, request: RunRequest) -> RunResult:
        return await run(self._cloud, await self._managed_path(sandbox_id), request)

    async def process_start(self, sandbox_id: str, request: ProcessStartRequest) -> Process:
        return await start_process(
            self._cloud, await self._managed_path(sandbox_id), sandbox_id, request
        )

    async def process_output(
        self, sandbox_id: str, process_id: str, *, cursor: str | None = None, wait_ms: int = 0
    ) -> OutputPage:
        return await process_page(
            self._cloud, await self._managed_path(sandbox_id), process_id, cursor, wait_ms
        )

    async def files_read(self, sandbox_id: str, path: str) -> FileStream:
        return await download(self._cloud, await self._managed_path(sandbox_id), path)

    async def files_write(
        self,
        sandbox_id: str,
        path: str,
        data: AsyncIterable[bytes],
        *,
        size: int,
        user: str | None = None,
    ) -> FileInfo:
        if user is not None:
            raise self._unsupported("files.write.user")
        return await upload(self._cloud, await self._managed_path(sandbox_id), path, data, size)
