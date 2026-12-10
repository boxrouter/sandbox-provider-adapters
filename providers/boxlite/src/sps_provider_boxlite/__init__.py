# SPDX-License-Identifier: PolyForm-Shield-1.0.0

from collections.abc import AsyncIterable, Mapping
from datetime import datetime
from decimal import Decimal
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

from .cloud import Cloud, timestamp
from .commands import OUTPUT_BYTES, RUN_TIMEOUT_MS, run
from .metadata import encode_metadata, metadata_digest, name_for, provision_metadata, read_labels
from .processes import RETAINED_BYTES, RETENTION_SECONDS, WAIT_MS
from .processes import output as process_page
from .processes import start as start_process
from .transfer import FILE_BYTES, download, upload
from .usage import usage_cost

IMAGE = "python:3.12-slim"
CPU = 2
MEMORY_MIB = 4096
MAX_LIFETIME_SECONDS = 86_400
RESOURCES = {"cpu": CPU, "memory_mib": MEMORY_MIB}


def _replay_key(operation: str, key: str) -> str:
    # SPS keys are opaque, while BoxLite Cloud accepts UUIDs only.
    return str(uuid5(NAMESPACE_URL, f"sps.boxlite.ai/{operation}/{key}"))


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
    if any(
        field not in RESOURCES or value != RESOURCES[field]
        for field, value in request.resources.items()
    ):
        raise SpsError("unsupported", "The BoxLite class offers 2 vCPU and 4096 MiB")
    lifetime = request.lifetime_seconds if request.lifetime_seconds is not None else 300
    if request.at_end != "destroyed" or not 0 < lifetime <= MAX_LIFETIME_SECONDS:
        raise SpsError("unsupported", "Unsupported BoxLite lifetime")
    return {
        "image": IMAGE,
        "cpus": CPU,
        "memory_mib": MEMORY_MIB,
        "env": dict(request.env),
        # BoxRouter owns the absolute lease. An idle timer can end a running process early.
        "auto_stop": 0,
        "auto_resume": False,
    }


def _sandbox(
    document: dict[str, Any], labels: Mapping[str, str], *, destroyed: bool = False
) -> Sandbox:
    created_at = timestamp(document["created_at"])
    running = document["status"] == "running"
    state = "destroyed" if destroyed else "running" if running else "stopped"
    if not destroyed and document["status"] == "paused":
        state = "paused"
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
            ),
            classes=(
                SandboxClass(
                    id="default",
                    name="Linux microVM",
                    ready=False,
                    resources={
                        "sizes": [{"cpu": CPU, "memory_mib": MEMORY_MIB}],
                        "default_size": {"cpu": CPU, "memory_mib": MEMORY_MIB},
                        "max_lifetime_seconds": MAX_LIFETIME_SECONDS,
                        "default_user": "root",
                    },
                    lifetime_enforced_by="router",
                    lifetime_timer={
                        "enforced_by": "router",
                        "at_end": ["destroyed"],
                        "counts_paused_time": False,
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
        metadata = encode_metadata(request.labels, request.lifetime_seconds or 300)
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
        try:
            current = await self._cloud.document("GET", path)
        except SpsError as error:
            if error.code != "not_found":
                raise
            return _sandbox(document, dict(request.labels), destroyed=True)
        if current.get("name") != name or current["box_id"] != sandbox_id:
            raise SpsError("not_found", "BoxLite sandbox identity changed")
        if current["status"] == "configured":
            current = await self._cloud.document(
                "POST",
                path + "/start",
                headers={"Idempotency-Key": _replay_key("start", idempotency_key)},
            )
            if current["status"] != "running":
                raise SpsError(
                    "unavailable", "BoxLite Cloud did not start the sandbox", outcome="unknown"
                )
        if current["status"] == "running":
            await provision_metadata(self._cloud, path, metadata)
        return _sandbox(current, dict(request.labels))

    async def get(self, sandbox_id: str) -> Sandbox:
        path = await self._cloud.box(sandbox_id)
        document = await self._cloud.document("GET", path)
        digest = metadata_digest(document)
        if digest is None or document["box_id"] != sandbox_id:
            raise SpsError("not_found", "BoxLite sandbox does not exist")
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
        if metadata_digest(document) is None or document["box_id"] != sandbox_id:
            raise SpsError("not_found", "BoxLite sandbox does not exist")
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
        document = await self._cloud.document("GET", path + "/usage")
        native_created_at = None
        if document.get("periods") == []:
            try:
                box = await self._cloud.document("GET", path)
            except SpsError as error:
                if error.code != "not_found":
                    raise
            else:
                if box["box_id"] == sandbox_id:
                    native_created_at = timestamp(box["created_at"])
        return usage_cost(sandbox_id, document, native_created_at=native_created_at)

    async def run(self, sandbox_id: str, request: RunRequest) -> RunResult:
        return await run(self._cloud, await self._cloud.box(sandbox_id), request)

    async def process_start(self, sandbox_id: str, request: ProcessStartRequest) -> Process:
        return await start_process(
            self._cloud, await self._cloud.box(sandbox_id), sandbox_id, request
        )

    async def process_output(
        self, sandbox_id: str, process_id: str, *, cursor: str | None = None, wait_ms: int = 0
    ) -> OutputPage:
        return await process_page(
            self._cloud, await self._cloud.box(sandbox_id), process_id, cursor, wait_ms
        )

    async def files_read(self, sandbox_id: str, path: str) -> FileStream:
        return await download(self._cloud, await self._cloud.box(sandbox_id), path)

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
        return await upload(self._cloud, await self._cloud.box(sandbox_id), path, data, size)
