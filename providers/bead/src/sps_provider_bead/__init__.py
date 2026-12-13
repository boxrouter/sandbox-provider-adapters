# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""SPS 1.1 over bead's sandbox and billing APIs."""

from __future__ import annotations

import base64
from collections.abc import AsyncIterable, Mapping
from contextlib import aclosing as _closing
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.utils import parsedate_to_datetime
from hashlib import sha256
import hmac
import json
import re
from urllib.parse import urlencode
from uuid import uuid4

import httpx
from sandbox_provider_spec.v1 import (
    Cost, CostLine, CreateRequest, DestroyResult, FileInfo, FileStream, OutputChunk,
    OutputPage, Process, ProcessStartRequest, Provider, ProviderTime, RunRequest, RunResult,
    Sandbox, SandboxPage, Size, SpsError, to_json,
)

from sps_provider_bead import facts
from sps_provider_bead.guest import READ_PROCESS, SUPERVISOR
from sps_provider_bead.transport import UNKNOWN, check, envelope, events, unavailable

LABEL_PREFIX = "sps.label."
PROVIDER_FILTER = {"sps.provider": "bead"}
CONTROL = "https://api.bead.run"
PROCESS_DIR = ".local/state/boxrouter"


def _unknown(message):
    return SpsError("provider_error", message, outcome=UNKNOWN)


def _stamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _sandbox_id(value):
    if not re.fullmatch("[a-z0-9-]{1,128}", value):
        raise SpsError("not_found", "Sandbox not found")
    return value


def _sandbox(data):
    started, deadline = _stamp(data["startedAt"]), _stamp(data["endAt"])
    return Sandbox(
        id=data["sandboxID"], sandbox_class="default", state=data["state"],
        size=Size(cpu=data["cpuCount"], memory_mib=data["memoryMB"]),
        region=None, image=data["templateID"],
        labels={k[len(LABEL_PREFIX):]: v for k, v in (data.get("metadata") or {}).items()
                if k.startswith(LABEL_PREFIX)},
        created_at=started, ends_at=deadline, at_end="destroyed",
        times=(ProviderTime("started", started, "startedAt"),
               ProviderTime("deadline", deadline, "endAt")),
    )


def _create_body(request):
    if (request.sandbox_class not in (None, "default") or request.snapshot is not None
            or request.image not in (None, "base") or request.at_end != "destroyed"):
        raise SpsError("unsupported", "bead offers the default class with the base image")
    if request.requirements:
        raise SpsError("unsupported", "bead does not offer the requested section")
    choices = facts.SIZES
    for key, value in request.resources.items():
        if value is None:
            continue
        values = value if isinstance(value, (list, tuple)) else (value,)
        if key == "cpu_min":
            choices = tuple(shape for shape in choices if shape[0] >= value)
        elif key == "memory_min_mib":
            choices = tuple(shape for shape in choices if shape[1] >= value)
        elif key == "disk_min_mib":
            choices = tuple(shape for shape in choices if shape[2] >= value)
        elif not (
            (key == "arch" and "amd64" in values)
            or (key == "kernel" and "dedicated" in values)
            or (key == "outbound_traffic" and all(item in facts.OUTBOUND for item in values))
        ):
            raise SpsError("unsupported", f"Unsupported sandbox resource {key}")
    if not choices:
        raise SpsError("unsupported", "No bead size meets this request")
    lifetime = request.lifetime_seconds
    if lifetime is None or lifetime > facts.MAX_LIFETIME:
        raise SpsError("unsupported", "Choose a lifetime within 24 hours")
    if lifetime < 1:
        raise SpsError("invalid_request", "Lifetime must be positive")
    cpu = choices[0][0] if choices != facts.SIZES or request.resources else 2
    return {
        "templateID": "base", "cpuCount": cpu, "timeout": lifetime, "envVars": dict(request.env),
        "metadata": {**PROVIDER_FILTER, **{LABEL_PREFIX + k: v for k, v in request.labels.items()}},
    }


def _default_user(user):
    if user is not None:
        raise SpsError("unsupported", "bead SPS uses the sandbox default user")


def _file_path(path):
    if (not path.startswith("/") or "\x00" in path or len(path.encode()) > 4096
            or any(len(component.encode()) > 255 for component in path.split("/"))):
        raise SpsError("invalid_request", "Invalid absolute file path")


class BeadProvider(Provider):
    def __init__(self, credentials: Mapping[str, str], *,
                 transport: httpx.AsyncBaseTransport | None = None):
        super().__init__(credentials)
        self._http = httpx.AsyncClient(transport=transport, trust_env=False,
                                       timeout=httpx.Timeout(90, connect=10))
        self._key = self.credentials["api_key"]

    async def _control(self, method, path, *, headers=None, **kwargs):
        response = await self._control_request(method, path, headers=headers, **kwargs)
        check(response)
        return response

    async def _control_request(self, method, path, *, headers=None, **kwargs):
        try:
            response = await self._http.request(
                method, CONTROL + path, headers={"X-API-Key": self._key, **(headers or {})},
                **kwargs,
            )
        except httpx.HTTPError as error:
            raise unavailable(error) from None
        return response

    @classmethod
    def static_discovery(cls):
        return facts.discovery()

    async def discovery(self):
        await self._control("GET", "/v2/sandboxes", params={"limit": 1})
        await self._control("GET", "/billing/usage", params={"limit": 1})
        return self.static_discovery()

    async def create(self, request: CreateRequest, *, idempotency_key: str) -> Sandbox:
        body = _create_body(request)
        canonical = json.dumps(to_json(request), sort_keys=True, separators=(",", ":")).encode()
        # The native create key binds metadata. Bind the complete SPS request
        # there too, without storing create-time environment values.
        body["metadata"]["sps.request"] = hmac.new(self._key.encode(), canonical, "sha256").hexdigest()
        result = await self._control_request(
            "POST", "/v2/sandboxes", json=body,
            headers={"Idempotency-Key": sha256(idempotency_key.encode()).hexdigest()},
        )
        accepted = result.headers.get("x-bead-accepted-sandbox-id")
        if (accepted and result.status_code == 409
                and result.json().get("message") in (
                    "sandbox lifecycle operation was superseded", "sandbox creation was superseded",
                )):
            receipt = await self._ended_create(accepted, request, body["cpuCount"])
            if receipt is not None:
                return receipt
        check(result)
        return await self.get(result.json()["sandboxID"])

    async def _ended_create(self, sandbox_id, request, cpu):
        # The keyed response identifies the original allocation. Its ready
        # event is still readable after the active record has gone away.
        result = await self._control("GET", f"/events/machine/{_sandbox_id(sandbox_id)}")
        rows = result.json()["events"]
        ready = next((row for row in rows if row["name"] == "machine.ready"), None)
        if ready is None:
            return None
        started = datetime.fromtimestamp(ready["occurred_unix_ms"] / 1000, UTC)
        return Sandbox(sandbox_id, "default", "destroyed", Size(cpu=cpu, memory_mib=2048 * cpu),
                       None, "base", dict(request.labels), started, None, "destroyed",
                       (ProviderTime("ready", started, "machine.ready"),))

    async def get(self, sandbox_id: str) -> Sandbox:
        result = await self._control("GET", f"/sandboxes/{_sandbox_id(sandbox_id)}")
        return _sandbox(result.json())

    async def list(self, *, labels: Mapping[str, str] | None = None, cursor=None,
                   limit=100) -> SandboxPage:
        metadata = {**PROVIDER_FILTER, **{LABEL_PREFIX + k: v for k, v in (labels or {}).items()}}
        params = {"metadata": urlencode(metadata), "limit": limit}
        if cursor is not None:
            params["nextToken"] = cursor
        response = await self._control("GET", "/v2/sandboxes", params=params)
        return SandboxPage([_sandbox(row) for row in response.json()],
                           response.headers.get("x-next-token"))

    async def destroy(self, sandbox_id: str) -> DestroyResult:
        path = f"/sandboxes/{_sandbox_id(sandbox_id)}"
        try:
            await self._control("DELETE", path)
        except SpsError as error:
            if error.code != "not_found":
                raise
            # The live record is gone. A retained billing record distinguishes
            # a repeated destroy from an ID the account never owned.
            await self._control("GET", "/billing/usage", params={"sandbox_id": sandbox_id, "limit": 1})
            return DestroyResult(sandbox_id, "destroyed")
        return DestroyResult(sandbox_id, "destroying")

    async def _guest(self, sandbox_id):
        data = (await self._control("GET", f"/sandboxes/{_sandbox_id(sandbox_id)}")).json()
        if data["state"] != "running":
            raise SpsError("conflict", "Sandbox is not running")
        domain = data.get("domain") or ""
        if not re.fullmatch(r"(?:[a-z0-9-]+\.)*bead\.run", domain):
            raise _unknown("bead returned an invalid sandbox domain")
        return f"https://49983-{sandbox_id}.{domain}", {"X-Access-Token": data["envdAccessToken"]}

    async def _command(self, sandbox_id, argv, *, env=None, user=None):
        endpoint, headers = await self._guest(sandbox_id)
        headers.update({"Content-Type": "application/connect+json", "Connect-Protocol-Version": "1"})
        _default_user(user)
        process = {"cmd": argv[0], "args": list(argv[1:]), "envs": dict(env or {})}
        try:
            async with self._http.stream(
                "POST", endpoint + "/process.Process/Start",
                headers=headers, content=envelope({"process": process, "stdin": False}),
            ) as response:
                check(response)
                async for event in events(response):
                    yield event
        except httpx.HTTPError as error:
            raise unavailable(error) from None

    async def _capture(self, sandbox_id, argv, *, env=None, user=None):
        stdout = bytearray()
        code = None
        async for event in self._command(sandbox_id, argv, env=env, user=user):
            if data := event.get("data", {}).get("stdout"):
                stdout.extend(base64.b64decode(data))
                if len(stdout) > 48 * 1024**2:
                    raise _unknown("bead command response exceeded its bound")
            if "end" in event:
                code = event["end"].get("exitCode", 0)
        if code != 0:
            raise _unknown("bead command supervisor failed")
        try:
            return json.loads(stdout)
        except ValueError:
            raise _unknown("Invalid bead command result") from None

    async def run(self, sandbox_id: str, request: RunRequest) -> RunResult:
        if not request.argv or request.timeout_ms < 1 or request.output_limit_bytes < 0:
            raise SpsError("invalid_request", "Invalid command arguments or limits")
        if request.timeout_ms > facts.LIMITS.run_timeout_ms:
            raise SpsError("unsupported", "Command deadline exceeds the supported limit")
        limit = min(request.output_limit_bytes, facts.LIMITS.output_bytes)
        data = await self._capture(
            sandbox_id, ["/usr/bin/python3", "-I", "-c", SUPERVISOR, "run",
                         str(request.timeout_ms / 1000), str(limit), request.cwd or "", *request.argv],
            env=request.env, user=request.user,
        )
        if data.get("error") == "cwd":
            raise SpsError("not_found", "Working directory not found")
        stdout, stderr = data["output"]
        binary = request.output == "base64"
        return RunResult(
            data["code"], "" if binary else base64.b64decode(stdout).decode("utf-8", "replace"),
            "" if binary else base64.b64decode(stderr).decode("utf-8", "replace"),
            *data["truncated"], timed_out=data.get("timed_out", False),
            stdout_base64=stdout if binary else None, stderr_base64=stderr if binary else None,
        )

    async def files_read(self, sandbox_id, path):
        _file_path(path)
        endpoint, headers = await self._guest(sandbox_id)
        try:
            request = self._http.build_request("GET", endpoint + "/files",
                                               params={"path": path}, headers=headers)
            response = await self._http.send(request, stream=True)
        except httpx.HTTPError as error:
            raise unavailable(error) from None
        try:
            check(response)
            size = response.headers.get("content-length")
            size = int(size) if size is not None else None
            if size is not None and size > facts.LIMITS.file_bytes:
                raise SpsError("too_large", "File exceeds 1 GiB")
        except BaseException:
            await response.aclose()
            raise

        async def chunks():
            count = 0
            try:
                yield b""
                async for part in response.aiter_bytes(65536):
                    count += len(part)
                    if count > facts.LIMITS.file_bytes:
                        raise SpsError("too_large", "File exceeds 1 GiB")
                    yield part
                if size is not None and count != size:
                    raise _unknown("Incomplete bead file download")
            except httpx.HTTPError as error:
                raise unavailable(error) from None
            finally:
                await response.aclose()

        stream = chunks()
        await anext(stream)  # Set up cleanup even if the caller closes before reading.
        return FileStream(size, stream)

    async def files_write(self, sandbox_id, path, data: AsyncIterable[bytes], *, size, user=None):
        _file_path(path)
        _default_user(user)
        if size < 0:
            raise SpsError("invalid_request", "Negative file size")
        if size > facts.LIMITS.file_bytes:
            raise SpsError("too_large", "File exceeds 1 GiB")
        endpoint, headers = await self._guest(sandbox_id)
        headers["Content-Type"] = "application/octet-stream"
        headers["Content-Length"] = str(size)

        async def body():
            count = 0
            # Hold the last chunk back until the input ends so an oversized
            # upload cannot publish a file of precisely the declared length.
            pending = b""
            async for part in data:
                count += len(part)
                if count > size:
                    raise SpsError("invalid_request", "Upload exceeded its length", outcome=UNKNOWN)
                if pending:
                    yield pending
                pending = part
            if count != size:
                raise SpsError("invalid_request", "Upload ended early", outcome=UNKNOWN)
            if pending:
                yield pending

        try:
            result = await self._http.post(endpoint + "/files", params={"path": path}, headers=headers, content=body())
        except httpx.HTTPError as error:
            raise unavailable(error) from None
        check(result)
        return FileInfo(path, size)

    async def process_start(self, sandbox_id: str, request: ProcessStartRequest) -> Process:
        if request.stdin:
            raise SpsError("unsupported", "bead SPS background processes do not accept stdin")
        if not request.argv:
            raise SpsError("invalid_request", "Missing command")
        _default_user(request.user)
        process_id = uuid4().hex
        directory = f"/home/user/{PROCESS_DIR}/{process_id}"
        start_time = datetime.now(UTC)
        async with _closing(self._command(
            sandbox_id, ["/usr/bin/python3", "-I", "-c", SUPERVISOR, "process",
                         directory, str(facts.LIMITS.process_output_bytes), request.cwd or "", *request.argv],
            env=request.env,
        )) as stream:
            ready = bytearray()
            async for event in stream:
                if data := event.get("data", {}).get("stdout"):
                    ready.extend(base64.b64decode(data))
                    if ready == b"cwd\n":
                        raise SpsError("not_found", "Working directory not found")
                    if ready == b"ready\n":
                        return Process(process_id, sandbox_id, start_time)
                if "end" in event:
                    break
        raise _unknown("bead background command did not start")

    async def process_output(self, sandbox_id, process_id, *, cursor=None, wait_ms=0):
        if not re.fullmatch(r"[a-f0-9]{32}", process_id):
            raise SpsError("not_found", "Process not found")
        offset = cursor if cursor is not None else "0.0"
        if not re.fullmatch(r"[0-9]{1,18}\.[0-9]{1,18}", offset):
            raise SpsError("invalid_request", "Invalid process cursor")
        data = await self._capture(
            sandbox_id, ["/usr/bin/python3", "-I", "-c", READ_PROCESS,
                         f"/home/user/{PROCESS_DIR}/{process_id}", *offset.split("."),
                         str(min(max(wait_ms, 0), facts.LIMITS.wait_ms) / 1000),
                         str(facts.LIMITS.process_retention_seconds)],
        )
        if data is None:
            raise SpsError("not_found", "Process not found")
        chunks, offsets, gap, out_closed, err_closed, code = data
        return OutputPage(
            [OutputChunk(("stdout", "stderr")[stream], text) for stream, text in chunks],
            ".".join(str(item) for item in offsets), gap, bool(out_closed), bool(err_closed),
            "running" if code is None else "exited", code,
        )

    async def cost(self, sandbox_id, *, created_at=None):
        params = {"sandbox_id": _sandbox_id(sandbox_id), "limit": 200}
        status, first, last, total, seen_at = None, None, None, Decimal(0), None
        while True:
            result = await self._control("GET", "/billing/usage", params=params)
            page = result.json()
            if status is None:
                status = page["sandbox_status"]
                seen_at = parsedate_to_datetime(result.headers["date"])
            if not page["postings"]:
                break
            for posting in page["postings"]:
                if posting["reconciliation_only"]:
                    continue
                start = posting["observed_from_unix_ms"]
                end = posting["observed_until_unix_ms"]
                first = start if first is None else min(first, start)
                last = end if last is None else max(last, end)
                total += Decimal(posting["charge_usd"])
            next_cursor = page["next_after_posting_id"]
            if next_cursor is None or next_cursor <= params.get("after_posting_id", 0):
                raise _unknown("Invalid bead billing cursor")
            params["after_posting_id"] = next_cursor
        if first is not None:
            start, end = (datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=value) for value in (first, last))
            lines = (CostLine("machine", total, start=start, end=end),)
            return Cost(sandbox_id, status, total, "reported", lines, end)
        if status == "final":
            return Cost(sandbox_id, status, total, "reported", (CostLine("machine", total),), seen_at)
        return Cost(sandbox_id, status, None, "reported", (), seen_at)

    async def aclose(self):
        await self._http.aclose()
