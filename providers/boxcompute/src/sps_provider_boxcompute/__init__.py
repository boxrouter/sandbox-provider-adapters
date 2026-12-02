# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""BoxCompute's public v2 VM API as a Sandbox Provider Spec adapter."""

from __future__ import annotations

import asyncio
import base64
import json
import re
import time
from collections.abc import AsyncIterable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import quote

import httpx
from sandbox_provider_spec.v1 import (
    ERROR_TABLE,
    Cost,
    CostLine,
    CreateRequest,
    DestroyResult,
    DirectoryEntry,
    DirectoryPage,
    Discovery,
    EntryType,
    FileInfo,
    FileStream,
    OutputPage,
    PathInfo,
    Process,
    ProcessStartRequest,
    Provider,
    RunRequest,
    RunResult,
    Sandbox,
    SandboxPage,
    Size,
    SpsError,
)

from sps_provider_boxcompute.facts import (
    API_BASE_URL,
    CLASS,
    DEFAULT_DISK_GIB,
    DEFAULT_SIZE,
    MAX_EXEC_OUTPUT_BYTES,
    MAX_EXEC_TIMEOUT_SECONDS,
    MAX_FILE_READ_RANGE_BYTES,
    MAX_FILE_WRITE_BYTES,
    MAX_LIST_LIMIT,
    SIZE_PROFILES,
    build_discovery,
)

REQUEST_TIMEOUT_S = 10
CONNECT_TIMEOUT_S = 3
READY_WAIT_S = 120
POLL_FIRST_S = 0.25
POLL_CAP_S = 5
MAX_FILE_BYTES = 1024 * 1024 * 1024
_METADATA_KEY = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,62}$")
_INVALID_METADATA_VALUE = re.compile(r"[\x00-\x1f\x7f-\x9f\ud800-\udfff]")
_ENV_KEY = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_API_ERRORS = {
    "AUTHENTICATION_REQUIRED": "unauthenticated",
    "INVALID_API_KEY": "unauthenticated",
    "INSUFFICIENT_SCOPE": "forbidden",
    "PERMISSION_DENIED": "forbidden",
    "ACCOUNT_SUSPENDED": "unavailable",
    "BILLING_ACCOUNT_FROZEN": "unavailable",
    "INSUFFICIENT_CREDIT": "quota_exceeded",
    "FEATURE_ACCESS_DENIED": "unsupported",
    "UNSUPPORTED_FEATURE": "unsupported",
    "INVALID_REQUEST": "invalid_request",
    "INVALID_PATH": "invalid_request",
    "INVALID_RANGE": "invalid_request",
    "INVALID_CURSOR": "invalid_request",
    "INVALID_IDEMPOTENCY_KEY": "invalid_request",
    "UNSUPPORTED_MEDIA_TYPE": "invalid_request",
    "CURSOR_STALE": "conflict",
    "DESTINATION_EXISTS": "conflict",
    "PRECONDITION_FAILED": "conflict",
    "EDIT_CONFLICT": "conflict",
    "IDEMPOTENCY_CONFLICT": "conflict",
    "NOT_FOUND": "not_found",
    "FILE_NOT_FOUND": "not_found",
    "PAYLOAD_TOO_LARGE": "too_large",
    "WORKSPACE_QUOTA_EXCEEDED": "quota_exceeded",
    "RUN_LIMIT_REACHED": "quota_exceeded",
    "AI_LIMIT_REACHED": "quota_exceeded",
    "RATE_LIMITED": "rate_limited",
    "SANDBOX_UNAVAILABLE": "unavailable",
    "SANDBOX_STOPPED": "unavailable",
    "SERVICE_UNAVAILABLE": "unavailable",
    "EXECUTION_TIMEOUT": "timeout",
}

_ENTRY_TYPES: dict[str, EntryType] = {
    "file": "file",
    "dir": "directory",
    "symlink": "symlink",
    "other": "other",
}


def _quote(value: str) -> str:
    return quote(value, safe="")


def _stamp_milliseconds(value: int | None) -> datetime | None:
    if value is None:
        return None
    return datetime.fromtimestamp(value / 1000, UTC)


def _valid_workspace_path(path: str) -> bool:
    if not isinstance(path, str) or len(path) > 4096:
        return False
    if path != "/workspace" and not path.startswith("/workspace/"):
        return False
    if "\x00" in path:
        return False
    return all(part not in {"", ".", ".."} for part in path.split("/")[2:])


def _metadata_matches(metadata: Mapping[str, str], wanted: Mapping[str, str]) -> bool:
    return all(metadata.get(key) == value for key, value in wanted.items())


def _cursor_encode(last_id: str, labels: Mapping[str, str]) -> str:
    payload = json.dumps(
        {"last_id": last_id, "labels": dict(labels)}, sort_keys=True, separators=(",", ":")
    ).encode()
    return base64.urlsafe_b64encode(payload).decode().rstrip("=")


def _cursor_decode(cursor: str, labels: Mapping[str, str]) -> str:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        payload = json.loads(raw)
        last_id = payload["last_id"]
        cursor_labels = payload["labels"]
    except (ValueError, KeyError, TypeError, json.JSONDecodeError):
        raise SpsError("invalid_request", "The BoxCompute list cursor is invalid") from None
    if not isinstance(last_id, str) or cursor_labels != dict(labels):
        raise SpsError("invalid_request", "The BoxCompute list cursor does not match these labels")
    return last_id


def _size_name(resources: Mapping[str, object]) -> str:
    allowed = {"cpu_min", "memory_min_mib", "outbound_traffic"}
    unsupported = set(resources) - allowed
    if unsupported:
        raise SpsError("unsupported", f"BoxCompute cannot meet resources.{sorted(unsupported)[0]}")

    cpu_min = resources.get("cpu_min", 0)
    memory_min_mib = resources.get("memory_min_mib", 0)
    if isinstance(cpu_min, bool) or not isinstance(cpu_min, (int, float, Decimal)):
        raise SpsError("invalid_request", "cpu_min must be numeric")
    if isinstance(memory_min_mib, bool) or not isinstance(memory_min_mib, (int, float, Decimal)):
        raise SpsError("invalid_request", "memory_min_mib must be numeric")
    if cpu_min < 0 or memory_min_mib < 0:
        raise SpsError("invalid_request", "resource minimums must be non-negative")

    for name, size in SIZE_PROFILES.items():
        if size.cpu >= cpu_min and size.memory_mib >= memory_min_mib:
            return name
    raise SpsError("unsupported", "No published BoxCompute size meets these resource minimums")


def _network_blocked(resources: Mapping[str, object]) -> bool:
    value = resources.get("outbound_traffic")
    if value is None:
        return False
    wanted = value if isinstance(value, (tuple, list)) else [value]
    if not all(kind in {"any_tcp", "udp"} for kind in wanted):
        raise SpsError("unsupported", "BoxCompute only documents Internet access or no NIC")
    return not wanted


def _api_error(response: httpx.Response) -> None:
    if response.status_code < 400:
        return
    try:
        body = response.json()
        api_code = body["code"]
        message = body["error"]
    except (ValueError, KeyError, TypeError):
        raise SpsError(
            "provider_error",
            f"BoxCompute answered HTTP {response.status_code} without a valid error document",
            outcome="unknown",
        ) from None
    code = _API_ERRORS.get(api_code)
    if code is None:
        raise SpsError(
            "provider_error",
            f"BoxCompute answered HTTP {response.status_code} with an undocumented error",
            outcome="unknown",
        )
    outcome = "unknown" if ERROR_TABLE[code][1] == "provider" else "failed"
    raise SpsError(
        code,
        str(message)[:1024],
        outcome=outcome,
        detail_code=api_code.lower(),
    )


class BoxComputeProvider(Provider):
    """SPS operations over BoxCompute's public v2 API."""

    lifetime_enforced_by = "router"

    def __init__(
        self,
        credentials: Mapping[str, str],
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        super().__init__(credentials)
        self.workspace_id = self.credentials["workspace_id"]
        self._http = httpx.AsyncClient(
            base_url=API_BASE_URL,
            headers={"Authorization": f"Bearer {self.credentials['api_key']}"},
            transport=transport,
            timeout=httpx.Timeout(REQUEST_TIMEOUT_S, connect=CONNECT_TIMEOUT_S),
        )
        self._deleted_ids: set[str] = set()

    async def _request(
        self,
        method: str,
        path: str,
        *,
        wall_timeout_s: float = REQUEST_TIMEOUT_S,
        **kwargs: Any,
    ) -> httpx.Response:
        try:
            async with asyncio.timeout(wall_timeout_s):
                response = await self._http.request(
                    method,
                    path,
                    timeout=wall_timeout_s,
                    **kwargs,
                )
        except (TimeoutError, httpx.TimeoutException):
            raise SpsError("timeout", "BoxCompute did not answer before the request deadline", outcome="unknown") from None
        except httpx.HTTPError:
            raise SpsError("unavailable", "BoxCompute is unreachable", outcome="unknown") from None
        _api_error(response)
        return response

    async def _json(self, method: str, path: str, **kwargs: Any) -> Any:
        response = await self._request(method, path, **kwargs)
        try:
            return response.json()
        except ValueError:
            raise SpsError("provider_error", "BoxCompute returned invalid JSON", outcome="unknown") from None

    async def discovery(self) -> Discovery:
        return build_discovery(self.provider_id, self.name)

    def _sandbox(self, raw: Mapping[str, Any], *, at_end: str | None = None) -> Sandbox:
        if raw.get("vmSandbox") is not True:
            raise SpsError("unsupported", "This adapter supports BoxCompute VM Sandboxes only")
        if raw.get("workspaceId") != self.workspace_id:
            raise SpsError("forbidden", "BoxCompute returned a Sandbox outside the selected workspace")
        state = raw.get("state")
        state_map = {
            "running": "running",
            "cold": "paused",
            "pending": "stopped",
            "expired": "destroyed",
        }
        if state not in state_map:
            raise SpsError("provider_error", "BoxCompute returned an unknown Sandbox state", outcome="unknown")
        size_name = raw.get("size", DEFAULT_SIZE)
        size = SIZE_PROFILES.get(size_name)
        if size is None:
            raise SpsError("provider_error", "BoxCompute returned an unknown VM size", outcome="unknown")
        disk_gib = raw.get("diskGiB")
        if isinstance(disk_gib, int) and not isinstance(disk_gib, bool):
            size = Size(cpu=size.cpu, memory_mib=size.memory_mib, disk_mib=disk_gib * 1024)
        metadata = raw.get("metadata") or {}
        if not isinstance(metadata, Mapping):
            raise SpsError("provider_error", "BoxCompute returned invalid Sandbox metadata", outcome="unknown")
        created_at = _stamp_milliseconds(raw.get("createdAt"))
        if created_at is None:
            raise SpsError("provider_error", "BoxCompute omitted Sandbox createdAt", outcome="unknown")
        return Sandbox(
            id=str(raw["id"]),
            sandbox_class=CLASS,
            state=state_map[state],
            size=size,
            region=None,
            image=None,
            labels={str(k): str(v) for k, v in metadata.items()},
            created_at=created_at,
            ends_at=None,
            at_end=at_end,
        )

    async def _wait_running(
        self,
        sandbox_id: str,
        first: Mapping[str, Any],
        *,
        at_end: str | None = None,
    ) -> Sandbox:
        deadline = time.monotonic() + READY_WAIT_S
        delay = POLL_FIRST_S
        raw: Mapping[str, Any] = first
        while True:
            if raw.get("state") == "running":
                return self._sandbox(raw, at_end=at_end)
            if raw.get("state") != "pending":
                raise SpsError("unavailable", "BoxCompute did not bring the VM to running state", outcome="unknown")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise SpsError("timeout", "BoxCompute VM is still provisioning", outcome="unknown")
            await asyncio.sleep(min(delay, remaining))
            raw = (await self._json("GET", f"/sandboxes/{_quote(sandbox_id)}"))["sandbox"]
            delay = min(delay * 2, POLL_CAP_S)

    async def create(self, request: CreateRequest, *, idempotency_key: str) -> Sandbox:
        if request.sandbox_class not in (None, CLASS):
            raise SpsError("unsupported", f"BoxCompute has no class {request.sandbox_class!r}")
        if request.requirements:
            raise SpsError("unsupported", "BoxCompute does not publish SPS requirement gates")
        if request.image is not None or request.snapshot is not None:
            raise SpsError("unsupported", "BoxCompute uses a fixed image and has no snapshot API")
        if request.env or request.env_from_secrets:
            raise SpsError("unsupported", "The create API has no persistent environment setting")
        if (
            request.preferences is not None
            or request.prepaid_hold is not None
            or request.registry_credentials is not None
            or request.build_context_id is not None
            or request.router_volume is not None
        ):
            raise SpsError("unsupported", "BoxCompute does not accept this routed create option")
        if request.at_end not in ("destroyed", "paused"):
            raise SpsError("unsupported", f"BoxCompute cannot end a Sandbox as {request.at_end!r}")
        if len(request.labels) > 16:
            raise SpsError("unsupported", "BoxCompute accepts at most 16 metadata labels")
        for key, value in request.labels.items():
            if (
                not _METADATA_KEY.fullmatch(key)
                or not isinstance(value, str)
                or len(value) > 256
                or _INVALID_METADATA_VALUE.search(value)
            ):
                raise SpsError("unsupported", "A label does not meet BoxCompute metadata limits")

        size_name = _size_name(request.resources)
        body: dict[str, Any] = {
            "workspaceId": self.workspace_id,
            "vmSandbox": True,
            "size": size_name,
            "diskGiB": DEFAULT_DISK_GIB,
            "blockNetwork": _network_blocked(request.resources),
            "autoResume": True,
        }
        if request.labels:
            body["metadata"] = dict(request.labels)
        result = await self._json(
            "POST",
            "/sandboxes",
            json=body,
            headers={"Idempotency-Key": idempotency_key},
        )
        raw = result["sandbox"]
        sandbox_id = str(raw["id"])
        if raw.get("state") == "pending":
            return await self._wait_running(sandbox_id, raw, at_end=request.at_end)
        return self._sandbox(raw, at_end=request.at_end)

    async def get(self, sandbox_id: str) -> Sandbox:
        raw = (await self._json("GET", f"/sandboxes/{_quote(sandbox_id)}"))["sandbox"]
        if raw.get("state") == "pending":
            return await self._wait_running(sandbox_id, raw)
        return self._sandbox(raw)

    async def list(
        self,
        *,
        labels: Mapping[str, str] | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> SandboxPage:
        wanted = dict(labels or {})
        if not 1 <= limit <= MAX_LIST_LIMIT:
            raise SpsError("invalid_request", f"limit must be between 1 and {MAX_LIST_LIMIT}")
        if len(wanted) > 16 or any(
            not _METADATA_KEY.fullmatch(key)
            or not isinstance(value, str)
            or len(value) > 256
            or _INVALID_METADATA_VALUE.search(value)
            for key, value in wanted.items()
        ):
            raise SpsError("unsupported", "BoxCompute metadata filters exceed its public limits")
        params = [("metadata", f"{key}={value}") for key, value in wanted.items()]
        page = await self._json("GET", "/sandboxes", params=params)
        boxes = [
            self._sandbox(raw)
            for raw in page["sandboxes"]
            if raw.get("vmSandbox") is True
            and raw.get("workspaceId") == self.workspace_id
            and _metadata_matches(raw.get("metadata") or {}, wanted)
        ]
        boxes.sort(key=lambda item: item.id)
        start = 0
        if cursor:
            last_id = _cursor_decode(cursor, wanted)
            for index, box in enumerate(boxes):
                if box.id == last_id:
                    start = index + 1
                    break
            else:
                raise SpsError("conflict", "BoxCompute list cursor is stale")
        selected = boxes[start : start + limit]
        next_cursor = None
        if start + limit < len(boxes) and selected:
            next_cursor = _cursor_encode(selected[-1].id, wanted)
        return SandboxPage(sandboxes=selected, next_cursor=next_cursor)

    async def destroy(self, sandbox_id: str, *, discard_unsaved: bool = False) -> DestroyResult:
        if discard_unsaved:
            raise SpsError("unsupported", "BoxCompute deletion removes the VM and its complete disk")
        await self._request("DELETE", f"/sandboxes/{_quote(sandbox_id)}")
        self._deleted_ids.add(sandbox_id)
        return DestroyResult(sandbox_id=sandbox_id, state="destroyed")

    async def pause(self, sandbox_id: str) -> Sandbox:
        result = await self._json("POST", f"/sandboxes/{_quote(sandbox_id)}/stop", json={})
        raw = result["sandbox"]
        return self._sandbox(raw)

    async def resume(self, sandbox_id: str, *, lifetime_seconds: int | None = None) -> Sandbox:
        del lifetime_seconds  # The router enforces lifetime; BoxCompute does not accept a TTL.
        raw = (await self._json("POST", f"/sandboxes/{_quote(sandbox_id)}/start", json={}))["sandbox"]
        if raw.get("state") == "pending":
            return await self._wait_running(sandbox_id, raw)
        return self._sandbox(raw)

    async def run(
        self, sandbox_id: str, request: RunRequest, *, idempotency_key: str | None = None
    ) -> RunResult:
        del idempotency_key  # The synchronous execute route does not accept a replay key.
        if request.user is not None:
            raise SpsError("unsupported", "BoxCompute does not publish a selectable VM user")
        if request.output != "text":
            raise SpsError("unsupported", "BoxCompute execute returns UTF-8 text, not exact bytes")
        if not 1 <= request.timeout_ms <= MAX_EXEC_TIMEOUT_SECONDS * 1000:
            raise SpsError("unsupported", "BoxCompute execution timeouts are limited to 900 seconds")
        if request.timeout_ms % 1000:
            raise SpsError("unsupported", "BoxCompute execution timeouts have one-second resolution")
        if not 1 <= request.output_limit_bytes <= MAX_EXEC_OUTPUT_BYTES:
            raise SpsError("unsupported", "BoxCompute execute returns at most 1 MiB of output")
        if request.cwd is not None and not _valid_workspace_path(request.cwd):
            raise SpsError("unsupported", "BoxCompute commands are confined to /workspace")
        if not 1 <= len(request.argv) <= 64 or any(not arg or len(arg) > 8192 for arg in request.argv):
            raise SpsError(
                "invalid_request",
                "BoxCompute accepts 1 to 64 command arguments of at most 8192 characters",
            )
        if len(request.env) > 64 or any(not _ENV_KEY.fullmatch(k) for k in request.env):
            raise SpsError("invalid_request", "Command environment variables do not meet API limits")
        timeout_seconds = request.timeout_ms // 1000
        body: dict[str, Any] = {
            "argv": list(request.argv),
            "timeoutSeconds": timeout_seconds,
            "maxOutputBytes": request.output_limit_bytes,
        }
        if request.cwd is not None:
            body["cwd"] = request.cwd
        if request.env:
            body["env"] = dict(request.env)
        result = await self._json(
            "POST",
            f"/sandboxes/{_quote(sandbox_id)}/execute",
            json=body,
            wall_timeout_s=timeout_seconds + REQUEST_TIMEOUT_S,
        )
        raw = result["result"]
        return RunResult(
            exit_code=raw["exitCode"],
            stdout=raw["stdout"],
            stderr=raw["stderr"],
            stdout_truncated=raw["stdoutTruncated"],
            stderr_truncated=raw["stderrTruncated"],
            timed_out=raw["timedOut"],
        )

    async def files_read(self, sandbox_id: str, path: str) -> FileStream:
        if not _valid_workspace_path(path):
            raise SpsError("invalid_request", "File paths must be under /workspace")
        context, first = await self._open_file_page(sandbox_id, path, 0, None)
        try:
            size = int(first.headers["X-BoxCompute-File-Size"])
            first_offset = int(first.headers["X-BoxCompute-Offset"])
            first_next = int(first.headers["X-BoxCompute-Next-Offset"])
            first_eof = first.headers["X-BoxCompute-EOF"].lower() == "true"
            first_cursor = first.headers.get("X-BoxCompute-Next-Cursor")
        except (KeyError, ValueError):
            await context.__aexit__(None, None, None)
            raise SpsError("provider_error", "BoxCompute omitted file range headers", outcome="unknown") from None
        if size > MAX_FILE_BYTES:
            await context.__aexit__(None, None, None)
            raise SpsError("too_large", "BoxCompute file reads are capped at 1 GiB")
        if first_offset != 0 or (not first_eof and not first_cursor):
            await context.__aexit__(None, None, None)
            raise SpsError("provider_error", "BoxCompute returned an invalid first file range", outcome="unknown")

        async def chunks() -> Any:
            current_context = context
            response = first
            context_open = True
            offset = 0
            next_offset = first_next
            next_cursor = first_cursor
            eof = first_eof
            try:
                while True:
                    try:
                        async for part in response.aiter_bytes(64 * 1024):
                            yield part
                    except httpx.HTTPError:
                        raise SpsError("unavailable", "BoxCompute file streaming was interrupted", outcome="unknown") from None
                    await current_context.__aexit__(None, None, None)
                    context_open = False
                    if eof:
                        break
                    offset = next_offset
                    current_context, response = await self._open_file_page(
                        sandbox_id, path, offset, next_cursor
                    )
                    context_open = True
                    try:
                        page_offset = int(response.headers["X-BoxCompute-Offset"])
                        next_offset = int(response.headers["X-BoxCompute-Next-Offset"])
                        eof = response.headers["X-BoxCompute-EOF"].lower() == "true"
                        next_cursor = response.headers.get("X-BoxCompute-Next-Cursor")
                    except (KeyError, ValueError):
                        await current_context.__aexit__(None, None, None)
                        context_open = False
                        raise SpsError("provider_error", "BoxCompute omitted file range headers", outcome="unknown") from None
                    if page_offset != offset or next_offset <= offset or (not eof and not next_cursor):
                        await current_context.__aexit__(None, None, None)
                        context_open = False
                        raise SpsError("provider_error", "BoxCompute returned an invalid file range", outcome="unknown")
            finally:
                if context_open:
                    await current_context.__aexit__(None, None, None)

        return FileStream(size=size, chunks=chunks())

    async def _open_file_page(
        self, sandbox_id: str, path: str, offset: int, cursor: str | None
    ) -> tuple[Any, httpx.Response]:
        params: dict[str, object] = {
            "path": path,
            "offset": offset,
            "maxBytes": MAX_FILE_READ_RANGE_BYTES,
        }
        if cursor is not None:
            params["cursor"] = cursor
        context = self._http.stream(
            "GET", f"/sandboxes/{_quote(sandbox_id)}/files/content", params=params
        )
        try:
            async with asyncio.timeout(REQUEST_TIMEOUT_S):
                response = await context.__aenter__()
        except (TimeoutError, httpx.TimeoutException):
            raise SpsError("timeout", "BoxCompute file read timed out", outcome="unknown") from None
        except httpx.HTTPError:
            raise SpsError("unavailable", "BoxCompute file read is unreachable", outcome="unknown") from None
        if response.status_code >= 400:
            try:
                await response.aread()
            finally:
                await context.__aexit__(None, None, None)
            _api_error(response)
        return context, response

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
            raise SpsError("unsupported", "BoxCompute does not publish a selectable VM user")
        if not _valid_workspace_path(path):
            raise SpsError("invalid_request", "File paths must be under /workspace")
        if not 0 <= size <= MAX_FILE_WRITE_BYTES:
            raise SpsError("unsupported", "BoxCompute file writes are limited to 8 MiB")
        await self._request(
            "PUT",
            f"/sandboxes/{_quote(sandbox_id)}/files/content",
            params={"path": path},
            content=data,
            headers={"Content-Type": "application/octet-stream", "Content-Length": str(size)},
        )
        return FileInfo(path=path, size=size)

    async def files_list(
        self, sandbox_id: str, path: str, *, cursor: str | None = None, limit: int = 100
    ) -> DirectoryPage:
        if not _valid_workspace_path(path):
            raise SpsError("invalid_request", "File paths must be under /workspace")
        if not 1 <= limit <= 1000:
            raise SpsError("invalid_request", "Directory page limit must be from 1 to 1000")
        params: dict[str, object] = {"path": path, "pageSize": limit}
        if cursor is not None:
            params["cursor"] = cursor
        page = await self._json("GET", f"/sandboxes/{_quote(sandbox_id)}/files/list", params=params)
        return DirectoryPage(
            entries=tuple(
                DirectoryEntry(item["name"], _ENTRY_TYPES[item["kind"]], item["size"])
                for item in page["entries"]
            ),
            next_cursor=page["nextCursor"],
        )

    async def files_mkdir(self, sandbox_id: str, path: str, *, parents: bool = False) -> None:
        if not _valid_workspace_path(path):
            raise SpsError("invalid_request", "File paths must be under /workspace")
        await self._request(
            "POST",
            f"/sandboxes/{_quote(sandbox_id)}/files/directory",
            params={"path": path},
            json={"recursive": parents},
        )

    async def files_remove(self, sandbox_id: str, path: str, *, recursive: bool = False) -> None:
        if not _valid_workspace_path(path):
            raise SpsError("invalid_request", "File paths must be under /workspace")
        await self._request(
            "DELETE",
            f"/sandboxes/{_quote(sandbox_id)}/files",
            params={"path": path, "recursive": str(recursive).lower(), "force": "false"},
        )

    async def files_exists(self, sandbox_id: str, path: str) -> PathInfo:
        if not _valid_workspace_path(path):
            raise SpsError("invalid_request", "File paths must be under /workspace")
        try:
            result = await self._json(
                "GET", f"/sandboxes/{_quote(sandbox_id)}/files/stat", params={"path": path}
            )
        except SpsError as error:
            if error.code == "not_found" and error.detail_code == "file_not_found":
                return PathInfo(exists=False, type=None)
            raise
        raw = result["file"]
        if raw["isSymbolicLink"]:
            kind: EntryType = "symlink"
        else:
            kind = _ENTRY_TYPES.get(raw["kind"], "other")
        return PathInfo(exists=True, type=kind)

    async def process_start(self, sandbox_id: str, request: ProcessStartRequest) -> Process:
        del sandbox_id, request
        raise SpsError(
            "unsupported",
            "BoxCompute exposes operations, but its public contract does not guarantee output retention",
        )

    async def process_output(
        self, sandbox_id: str, process_id: str, *, cursor: str | None = None, wait_ms: int = 0
    ) -> OutputPage:
        del sandbox_id, process_id, cursor, wait_ms
        raise SpsError(
            "unsupported",
            "BoxCompute exposes operations, but its public contract does not guarantee output retention",
        )

    async def cost(self, sandbox_id: str, *, created_at: datetime | None = None) -> Cost:
        del created_at
        encoded_id = _quote(sandbox_id)
        if sandbox_id in self._deleted_ids:
            response = await self._request("GET", f"/deleted-sandboxes/{encoded_id}/costs")
        else:
            try:
                response = await self._request("GET", f"/sandboxes/{encoded_id}/costs")
            except SpsError as error:
                if error.code != "not_found":
                    raise
                response = await self._request("GET", f"/deleted-sandboxes/{encoded_id}/costs")
        try:
            payload = response.json()["costs"]
            sandbox = payload["sandbox"]
            settled_micros = int(sandbox["settledMicros"])
            payload["runs"]
            payload["running"]
            payload["estimates"]
        except (ValueError, KeyError, TypeError):
            raise SpsError("provider_error", "BoxCompute returned invalid cost data", outcome="unknown") from None

        # The public API has no settlement deadline or immutability guarantee. Even when it has
        # no running rows, do not mark a provider-reported amount final.
        status = "accruing"
        as_of = self._cost_as_of(response)
        amount = Decimal(settled_micros) / Decimal(1_000_000)
        return Cost(
            sandbox_id=sandbox_id,
            status=status,
            total_usd=amount,
            source="reported",
            lines=(CostLine(item="settled_compute", amount_usd=amount),),
            as_of=as_of,
        )

    @staticmethod
    def _cost_as_of(response: httpx.Response) -> datetime:
        date_header = response.headers.get("date")
        if date_header:
            try:
                parsed = parsedate_to_datetime(date_header)
                return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
            except (TypeError, ValueError, OverflowError):
                raise SpsError("provider_error", "BoxCompute returned an invalid Date header", outcome="unknown") from None
        raise SpsError("provider_error", "BoxCompute omitted the response Date header", outcome="unknown")

    async def aclose(self) -> None:
        await self._http.aclose()
