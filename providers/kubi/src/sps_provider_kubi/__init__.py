# SPDX-FileCopyrightText: Kubi
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""Kubi as an SPS 1.1 provider: a sandbox is a disposable Kubi screen, a Linux desktop in its own VM.

Every call goes to Kubi's public API (`https://api.trykubi.com/v1`, docs.trykubi.com) with the
account's API key. The adapter keeps nothing between calls:

- A sandbox is a disposable screen named `sps-<digest of the Idempotency-Key>`. The adapter reads,
  lists and deletes only screens with that prefix, so a key that also holds an account's own
  screens never lets a consumer touch them.
- Create sends the consumer's `Idempotency-Key` to Kubi, which keeps it 24 hours for screens, and
  long-polls the create operation until the screen runs. The lifetime is the screen's end time.
- Labels are Kubi labels, all of them the caller's. Create-time `env` goes into a file in the
  screen that each command sources before the command's own env; the screen's name marks the
  screens that have one.
- `run` and the processes are Kubi exec: argv with no shell, a time limit that ends the command's
  process group, output read by byte offset. An argv or env past what one exec call takes goes
  into a file that a small bash launcher reads, so SPS's 32 KiB argument reaches the program. `cost` reads the screen's spend record, which Kubi
  keeps after the screen is deleted.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
import shlex
import time
import uuid
from collections.abc import AsyncIterable, AsyncIterator, Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx
from sandbox_provider_spec.v1 import (
    AccountCapacity,
    Concurrency,
    Cost,
    CostLine,
    CreateRequest,
    DestroyResult,
    DirectoryEntry,
    DirectoryPage,
    Discovery,
    FileInfo,
    FileStream,
    OutputChunk,
    OutputPage,
    PathInfo,
    Process,
    ProcessStartRequest,
    Provider,
    RunRequest,
    RunResult,
    Sandbox,
    SandboxPage,
    SpsError,
    StoredArtifacts,
)

from sps_provider_kubi.facts import (
    CLASS,
    DISK_MIB,
    ENV_BYTES,
    ENV_PATH,
    ENV_SUFFIX,
    GATES,
    HOME,
    IMAGE,
    LIMITS,
    LIST_LIMIT,
    MAX_LIFETIME_S,
    MAX_WAIT_S,
    MIN_LIFETIME_S,
    NAME_PREFIX,
    OUTBOUND,
    PAGE_BYTES,
    REGION,
    SIZE,
    build_discovery,
)

__all__ = ["KubiProvider"]

DEFAULT_ENDPOINT = "https://api.trykubi.com"
CREATE_WAIT_S = 300  # a blank screen runs in about 20 s; a busy host can take longer
READ_WAIT_S = 60  # how long create keeps reading the screen it made through a busy API

# Kubi's error codes by HTTP status, to SPS codes. Kubi's `outcome` says whether anything ran.
_STATUS = {
    400: "invalid_request",
    401: "unauthenticated",
    402: "quota_exceeded",
    403: "forbidden",
    404: "not_found",
    409: "conflict",
    413: "too_large",
    415: "invalid_request",
    422: "unsupported",
    429: "rate_limited",
    500: "provider_error",
    502: "unavailable",
    503: "unavailable",
    504: "timeout",
}
_CODES = {
    "NO_CAPACITY": "unavailable",
    "CONTROL_HELD": "unavailable",
    "SCREEN_UNAVAILABLE": "unavailable",
    "SCREEN_NOT_RUNNING": "conflict",
    "OUTCOME_UNKNOWN": "timeout",
    "PAYLOAD_TOO_LARGE": "too_large",
    "UNSUPPORTED_CAPABILITY": "unsupported",
    "URL_NOT_ALLOWED": "invalid_request",
}
_ENV_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")  # a name a shell can export
# What one Kubi exec call takes; past any of them the command goes through a launcher file.
_EXEC_ITEMS, _EXEC_ITEM_CHARS = 200, 4000
_EXEC_ENV_NAMES, _EXEC_ENV_NAME_CHARS, _EXEC_ENV_CHARS = 50, 64, 4000
_LAUNCHER = (
    'mapfile -d "" -t a < "$1" && rm -f -- "$1" || exit 127; '
    f'[ "${{a[0]}}" = 1 ] && . {ENV_PATH}; '
    'n=${a[1]}; i=2; while [ "$n" -gt 0 ]; do export "${a[$i]}"; i=$((i + 1)); n=$((n - 1)); done; '
    'exec "${a[@]:$i}"'
)
_PENDING = {"queued", "running", "reconciling"}  # Kubi's operation statuses before an end
_PROVIDER_FAULT = {"unavailable", "timeout", "provider_error"}  # codes that may be outcome unknown
_BLOCKED = {"hold", "closing", "closed"}  # billing states in which Kubi refuses a start
_RUNNING = {"provisioning", "starting", "running", "restarting"}
_STOPPED = {"stopping", "stopped"}
_GONE = {"deleting", "deleted"}  # the only states in which a screen has ended
_OURS_MAX = 4096  # sandboxes whose env marker is cached
_ENDED = {"exited", "killed", "timed_out"}
_SIGNALS = {"HUP": 1, "INT": 2, "QUIT": 3, "KILL": 9, "SEGV": 11, "PIPE": 13, "TERM": 15}


def _stamp(text: str | None) -> datetime | None:
    return datetime.fromisoformat(text) if text else None


def _name(idempotency_key: str, body_digest: str, env: bool) -> str:
    """`sps-<key digest>-<body digest>`, then `-e` with a create-time env file: the name tells a
    replay with another body apart, and never changes."""
    key = hashlib.sha256(idempotency_key.encode()).hexdigest()[:24]
    return f"{NAME_PREFIX}{key}-{body_digest}{ENV_SUFFIX if env else ''}"


def _exit_code(e: Mapping[str, Any]) -> int | None:
    if e.get("exit_code") is not None:
        return int(e["exit_code"])
    sig = e.get("signal")
    if sig:
        sig = str(sig).upper().removeprefix("SIG")
        return 128 + (int(sig) if sig.isdigit() else _SIGNALS.get(sig, 15))
    return None


def _check_env(env: Mapping[str, str]) -> None:
    """Shell names, for create-time env and a command's own alike, up to SPS's 64 KiB."""
    size = 0
    for key, value in env.items():
        if not _ENV_KEY.fullmatch(key):
            raise SpsError("invalid_request", f"env name {key!r} is not a shell name")
        if "\0" in value:
            raise SpsError("invalid_request", f"env {key} holds a NUL byte")
        size += len(key.encode()) + len(value.encode())
    if size > ENV_BYTES:
        raise SpsError("too_large", f"env is over {ENV_BYTES} bytes")


def _knob_fits(wanted: object, offered: object) -> bool:
    """SPS matching: a yes/no knob fits the same value, a pick-one knob one of a list, `any` all."""
    if wanted == "any":
        return True
    if isinstance(offered, bool):
        return isinstance(wanted, bool) and wanted is offered
    return offered in wanted if isinstance(wanted, list) else wanted == offered


def _exec_fits(argv: list[str], env: Mapping[str, str]) -> bool:
    return (
        len(argv) <= _EXEC_ITEMS
        and all(len(item) <= _EXEC_ITEM_CHARS for item in argv)
        and len(env) <= _EXEC_ENV_NAMES
        and all(
            len(k) <= _EXEC_ENV_NAME_CHARS and len(v) <= _EXEC_ENV_CHARS for k, v in env.items()
        )
    )


class KubiProvider(Provider):
    """SPS 1.1 over Kubi's public screens API."""

    def __init__(
        self,
        credentials: Mapping[str, str],
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        endpoint: str = DEFAULT_ENDPOINT,
    ) -> None:
        super().__init__(credentials)
        # The key only ever goes to api.trykubi.com (the manifest's api_domains); `endpoint` is for tests.
        endpoint = endpoint.rstrip("/")
        self._http = httpx.AsyncClient(
            base_url=f"{endpoint}/v1",
            headers={
                "Authorization": f"Bearer {self.credentials['api_key']}",
                "User-Agent": "sps-provider-kubi",
            },
            transport=transport,
            timeout=httpx.Timeout(60.0, connect=10.0),
        )
        self._ours: dict[str, bool] = {}  # sandbox id -> whether it has a create-time env file

    # -- transport ------------------------------------------------------------

    @staticmethod
    def _error(resp: httpx.Response) -> SpsError:
        try:
            body = resp.json()["error"]
            kubi, message = str(body.get("code", "")), str(body.get("message", ""))
            retry = body.get("retry_after")
            outcome = body.get("outcome")
        except (ValueError, KeyError, TypeError, AttributeError):
            kubi, message, retry, outcome = "", f"Kubi answered HTTP {resp.status_code}", None, None
        code = _CODES.get(kubi) or _STATUS.get(resp.status_code, "provider_error")
        if kubi == "FILE_NOT_FOUND" and "is a folder" in message:
            code = "invalid_request"
        if kubi in ("IDEMPOTENCY_KEY_REUSED", "IDEMPOTENCY_KEY_IN_USE"):
            code = "conflict"
        provider_fault = code in ("unavailable", "timeout", "provider_error")
        if outcome == "unknown":
            out = "unknown"
        elif outcome == "not_applied" or not provider_fault:
            out = "failed"
        else:
            out = "unknown"
        if retry is None and resp.headers.get("retry-after", "").isdigit():
            retry = int(resp.headers["retry-after"])
        text = f"{kubi}: {message}" if kubi else message
        return SpsError(
            code,
            text[:1000],
            outcome=out,
            retry_after_seconds=int(retry) if isinstance(retry, (int, float)) else None,
        )

    async def _req(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        try:
            resp = await self._http.request(method, path, **kwargs)
        except httpx.TimeoutException:
            raise SpsError("timeout", "Kubi did not answer in time", outcome="unknown") from None
        except httpx.HTTPError:
            raise SpsError("unavailable", "Kubi is unreachable", outcome="unknown") from None
        if resp.status_code >= 400:
            raise self._error(resp)
        return resp

    async def _json(self, method: str, path: str, **kwargs: Any) -> Any:
        resp = await self._req(method, path, **kwargs)
        try:
            body = resp.json()
        except ValueError:
            raise SpsError(
                "provider_error", "Kubi's reply was not JSON", outcome="unknown"
            ) from None
        if not isinstance(body, dict):
            raise SpsError("provider_error", "Kubi's reply was not an object", outcome="unknown")
        return body

    # -- screens ----------------------------------------------------------------

    async def _screen(self, sandbox_id: str) -> dict[str, Any]:
        """A screen the adapter made; any other screen is unknown to it."""
        screen = await self._json("GET", f"/screens/{sandbox_id}")
        if (
            not str(screen.get("name", "")).startswith(NAME_PREFIX)
            or screen.get("kind") != "disposable"
        ):
            raise SpsError("not_found", f"No sandbox {sandbox_id}")
        # A screen's name and kind never change, so a command needs no read of its own. The cache
        # is bounded, so one provider serving many sandboxes never grows without end.
        if len(self._ours) >= _OURS_MAX:
            self._ours.clear()
        self._ours[sandbox_id] = str(screen.get("name", "")).endswith(ENV_SUFFIX)
        return screen

    @staticmethod
    def _to_sandbox(screen: Mapping[str, Any]) -> Sandbox:
        state = screen.get("state")
        # Only the named ends are destroyed: `waiting` or a state Kubi adds later is a live screen.
        # The adapter stops a screen only through `pause`, so a stopped screen is a paused sandbox;
        # a failed one still exists and runs nothing.
        mapped = (
            "destroyed"
            if state in _GONE
            else "paused"
            if state in _STOPPED
            else "stopped"
            if state == "failed"
            else "running"
        )
        labels = dict(screen.get("labels") or {})
        ends = _stamp(screen.get("ends_at"))
        if not isinstance(screen.get("id"), str):
            raise SpsError("provider_error", "Kubi's screen has no id", outcome="unknown")
        return Sandbox(
            id=screen["id"],
            sandbox_class=CLASS,
            state=mapped,
            size=SIZE,
            region=REGION,
            image=IMAGE,
            labels=labels,
            created_at=_stamp(screen.get("created_at")) or datetime.now(UTC),
            ends_at=ends,
            at_end="destroyed" if ends else None,
        )

    def _plan(self, request: CreateRequest) -> tuple[dict[str, Any], dict[str, str]]:
        if request.snapshot is not None:
            raise SpsError("unsupported", "Kubi restores no snapshots through SPS")
        if request.sandbox_class != CLASS:
            raise SpsError("unsupported", f"Kubi has no class {request.sandbox_class!r}")
        if request.at_end != "destroyed":
            raise SpsError("unsupported", "A Kubi sandbox ends destroyed")
        if request.secrets:
            raise SpsError("invalid_request", "Kubi does not claim hidden_secrets")
        for gate, wanted in dict(request.requirements).items():
            variants = GATES.get(gate)
            if variants is None:
                raise SpsError("unsupported", f"Kubi does not claim the section {gate!r}")
            # Every knob asked of a section must fit the claimed variant, not only the section's name.
            if not isinstance(wanted, Mapping) or not any(
                all(k in v and _knob_fits(w, v[k]) for k, w in wanted.items()) for v in variants
            ):
                raise SpsError("unsupported", f"Kubi cannot meet {gate} {wanted!r}")
        if request.image not in (None, IMAGE):
            raise SpsError("unsupported", f"Kubi offers only the {IMAGE!r} image")
        for key, value in dict(request.resources).items():
            if value is None:
                continue
            ok = {
                "cpu_min": lambda v: float(v) <= SIZE.cpu,
                "memory_min_mib": lambda v: float(v) <= SIZE.memory_mib,
                "disk_min_mib": lambda v: float(v) <= DISK_MIB,
                "region": lambda v: v in (REGION, "FR", "EU", "EEA"),
                "kernel": lambda v: "dedicated" in (v if isinstance(v, list) else [v]),
                "arch": lambda v: "amd64" in (v if isinstance(v, list) else [v]),
                "root": lambda v: "sudo" in (v if isinstance(v, list) else [v]),
                "long_running": lambda v: True,
                "extendable_lifetime": lambda v: True,
                "max_lifetime_seconds": lambda v: float(v) <= MAX_LIFETIME_S,
                "paused_retention_seconds": lambda v: float(v) <= 604_800,
                "outbound_traffic": lambda v: set(v if isinstance(v, list) else [v])
                <= set(OUTBOUND),
            }.get(key)
            if ok is None or not ok(value):
                raise SpsError("unsupported", f"Kubi cannot meet resources.{key}={value!r}")
        body: dict[str, Any] = {"kind": "disposable", "labels": dict(request.labels)}
        lifetime = request.lifetime_seconds
        if lifetime is not None:
            if not isinstance(lifetime, int) or lifetime < 1:
                raise SpsError("invalid_request", "lifetime_seconds must be an integer >= 1")
            if lifetime > MAX_LIFETIME_S:
                raise SpsError("unsupported", f"A Kubi sandbox lives at most {MAX_LIFETIME_S} s")
            if lifetime < MIN_LIFETIME_S:
                raise SpsError("unsupported", f"A Kubi sandbox lives at least {MIN_LIFETIME_S} s")
            body["ends_in_s"] = lifetime
        env = dict(request.env)
        _check_env(env)
        return body, env

    async def _wait_operation(self, op_id: str) -> None:
        deadline = time.monotonic() + CREATE_WAIT_S
        while True:
            started = time.monotonic()
            try:
                op = await self._json("GET", f"/operations/{op_id}", params={"wait_s": MAX_WAIT_S})
            except SpsError as error:
                # A busy API or a dropped poll changes nothing: wait it out within the deadline.
                if error.code not in ("rate_limited", "unavailable", "timeout"):
                    raise
                if time.monotonic() > deadline:
                    raise SpsError(
                        "timeout", "The screen did not start in time", outcome="unknown"
                    ) from None
                await asyncio.sleep(min(30, max(1, error.retry_after_seconds or 1)))
                continue
            status = op.get("status")
            if status == "succeeded":
                return
            if status not in _PENDING:
                err = op.get("error") or {}
                code = str(err.get("code", "")) if isinstance(err, dict) else ""
                message = str(err.get("message", "")) if isinstance(err, dict) else ""
                raise SpsError(
                    _CODES.get(
                        code,
                        "quota_exceeded"
                        if code in ("PAYMENT_REQUIRED", "CREDIT_EXHAUSTED", "QUOTA_EXCEEDED")
                        else "provider_error",
                    ),
                    f"Kubi's operation {status}: {code} {message}"[:1000],
                    outcome="failed",
                )
            if time.monotonic() > deadline:
                raise SpsError("timeout", "The screen did not start in time", outcome="unknown")
            # The long poll holds while the operation runs; a quick answer still waits a second.
            await asyncio.sleep(max(0, 1 - (time.monotonic() - started)))

    # -- operations -------------------------------------------------------------

    @classmethod
    def static_discovery(cls) -> Discovery:
        return build_discovery(provider_id=cls.provider_id, provider_name=cls.name)

    async def discovery(self) -> Discovery:
        await self._json("GET", "/me")  # proves the key
        return build_discovery(provider_id=self.provider_id, provider_name=self.name)

    async def create(self, request: CreateRequest, *, idempotency_key: str) -> Sandbox:
        body, env = self._plan(request)
        # The body's digest is part of the screen's name, so a replay with another body is
        # refused here: Kubi answers a replayed key with the first screen whatever the body.
        digest = hashlib.sha256(
            json.dumps(
                {
                    "r": dict(request.resources),
                    "q": dict(request.requirements),
                    "i": request.image,
                    "l": request.lifetime_seconds,
                    "e": env,
                    "b": dict(request.labels),
                    "c": request.sandbox_class,
                },
                sort_keys=True,
                default=str,
            ).encode()
        ).hexdigest()[:16]
        body["name"] = _name(idempotency_key, digest, bool(env))
        resp = await self._req(
            "POST", "/screens", json=body, headers={"Idempotency-Key": idempotency_key}
        )
        # A replay answers with the first create's operation: its screen is the sandbox, whatever
        # has happened to it since, and may be in use.
        replayed = resp.headers.get("idempotent-replayed") == "true"
        try:
            op = resp.json()
        except ValueError:
            op = None
        screen_id = op.get("screen_id") if isinstance(op, dict) else None
        if not isinstance(screen_id, str) or not isinstance(op.get("id"), str):
            raise SpsError("provider_error", "Kubi's create named no screen", outcome="unknown")
        try:
            screen = await self._read_made(screen_id)
        except SpsError as error:
            if error.code != "not_found":
                raise
            if not replayed:
                # Kubi accepted this create, so a 404 now cannot mean nothing happened.
                raise SpsError(
                    "unavailable", "Kubi's new screen could not be read", outcome="unknown"
                ) from None
            # A replay after the sandbox was destroyed: Kubi reads a deleted screen as 404, and
            # its spend record keeps the name, so a different body is still a conflict.
            try:
                spend = await self._json("GET", f"/screens/{screen_id}/spend")
            except SpsError as read:
                raise SpsError(
                    "unavailable",
                    "Kubi's ended screen could not be read",
                    outcome="unknown",
                    retry_after_seconds=read.retry_after_seconds,
                ) from None
            if spend.get("name") != body["name"]:
                raise SpsError(
                    "conflict", "Idempotency-Key was used with a different body"
                ) from None
            return Sandbox(
                id=screen_id,
                sandbox_class=CLASS,
                state="destroyed",
                size=SIZE,
                region=REGION,
                image=IMAGE,
                labels=dict(request.labels),
                created_at=_stamp(op.get("created_at")) or datetime.now(UTC),
                ends_at=None,
                at_end=None,
            )
        if screen.get("name") != body["name"]:
            raise SpsError("conflict", "Idempotency-Key was used with a different body")
        try:
            return await self._finish_create(screen, op, env, replayed)
        except SpsError as error:
            # Ours (the name matched) and refused, not merely slow: delete it rather than leave it running,
            # perhaps with no end time. Never on a replay, a rate limit or an unknown outcome: the
            # screen is kept, and a resend with the same key finishes the create on it.
            if not (replayed or error.outcome == "unknown" or error.code == "rate_limited"):
                try:
                    await self._req(
                        "DELETE",
                        f"/screens/{screen_id}",
                        headers={"Idempotency-Key": f"sps-destroy-{screen_id}"},
                    )
                except SpsError:
                    pass  # not deleted: the screen stays, so the create had an effect
                else:
                    raise
            # The screen stays, so the outcome is unknown: the caller resends with the same key.
            raise SpsError(
                error.code if error.code in _PROVIDER_FAULT else "unavailable",
                error.message,
                outcome="unknown",
                retry_after_seconds=error.retry_after_seconds,
            ) from None

    async def _read_made(self, screen_id: str) -> dict[str, Any]:
        """A screen this create made, read through a busy API. It exists, so a read that still
        fails leaves the outcome unknown and a resend with the same key finds it."""
        deadline = time.monotonic() + READ_WAIT_S
        while True:
            try:
                return await self._json("GET", f"/screens/{screen_id}")
            except SpsError as error:
                if error.code == "not_found":
                    raise
                busy = error.code in ("rate_limited", "unavailable", "timeout")
                if busy and time.monotonic() < deadline:
                    await asyncio.sleep(min(10, max(1, error.retry_after_seconds or 1)))
                    continue
                raise SpsError(
                    error.code if error.code in _PROVIDER_FAULT else "unavailable",
                    error.message,
                    outcome="unknown",
                    retry_after_seconds=error.retry_after_seconds,
                ) from None

    async def _finish_create(
        self, screen: dict[str, Any], op: dict[str, Any], env: dict[str, str], replayed: bool
    ) -> Sandbox:
        screen_id = screen["id"]
        state = screen.get("state")
        if replayed and (state in _GONE or state in _STOPPED or state == "failed"):
            # The first create's sandbox as it is now: a screen that started and was stopped since
            # had its env file written then, and one that ended is reported ended.
            return self._to_sandbox(screen)
        if state != "running":
            if state in _GONE or state == "failed":
                raise SpsError("provider_error", "The screen failed to start", outcome="failed")
            await self._wait_operation(op["id"])
        if env:
            # On a replay this writes the same file again: the first create may have ended before it.
            text = "".join(f"export {k}={shlex.quote(v)}\n" for k, v in env.items())
            await self._req(
                "PUT",
                f"/screens/{screen_id}/files",
                params={"path": ENV_PATH, "mode": "0600"},
                content=text.encode(),
                headers={"Content-Type": "application/octet-stream"},
            )
        return self._to_sandbox(await self._read_made(screen_id))

    async def get(self, sandbox_id: str) -> Sandbox:
        return self._to_sandbox(await self._screen(sandbox_id))

    async def list(
        self,
        *,
        labels: Mapping[str, str] | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> SandboxPage:
        if not 1 <= limit <= LIST_LIMIT:
            raise SpsError("invalid_request", f"limit must be 1 to {LIST_LIMIT}")
        params: list[tuple[str, str]] = [("kind", "disposable"), ("limit", str(limit))]
        # Kubi filters by one label; the rest are checked below.
        params += [("label", f"{k}:{v}") for k, v in list(dict(labels or {}).items())[:1]]
        if cursor:
            params.append(("after", cursor))
        page = await self._json("GET", "/screens", params=params)
        boxes = []
        for screen in page.get("data", []):
            if not str(screen.get("name", "")).startswith(NAME_PREFIX):
                continue
            box = self._to_sandbox(screen)
            want = dict(labels or {})
            if box.state != "destroyed" and all(box.labels.get(k) == v for k, v in want.items()):
                boxes.append(box)
        return SandboxPage(sandboxes=boxes, next_cursor=page.get("next"))

    async def destroy(self, sandbox_id: str) -> DestroyResult:
        self._ours.pop(sandbox_id, None)
        try:
            screen = await self._screen(sandbox_id)
        except SpsError as error:
            if error.code != "not_found":
                raise
            # An ended sandbox is no longer readable; Kubi's spend record says whether it was ours.
            spend = await self._spend(sandbox_id)
            if spend is None or not str(spend.get("name", "")).startswith(NAME_PREFIX):
                raise
            return DestroyResult(sandbox_id=sandbox_id, state="destroyed")
        if screen.get("state") in _GONE:
            return DestroyResult(sandbox_id=sandbox_id, state="destroyed")
        try:
            await self._req(
                "DELETE",
                f"/screens/{sandbox_id}",
                headers={"Idempotency-Key": f"sps-destroy-{sandbox_id}"},
            )
        except SpsError as error:
            if error.code == "not_found":
                return DestroyResult(sandbox_id=sandbox_id, state="destroyed")
            if error.code != "conflict":
                raise
            # Refused, as while another operation moves the screen (OPERATION_IN_PROGRESS): it is
            # destroyed only if it is already ending; otherwise the refusal is the answer.
            try:
                again = await self._json("GET", f"/screens/{sandbox_id}")
            except SpsError as read_error:
                if read_error.code == "not_found":
                    return DestroyResult(sandbox_id=sandbox_id, state="destroyed")
                raise error from None
            if again.get("state") in _GONE:
                return DestroyResult(sandbox_id=sandbox_id, state="destroyed")
            raise SpsError(
                "conflict", error.message, retry_after_seconds=error.retry_after_seconds or 5
            ) from None
        return DestroyResult(sandbox_id=sandbox_id, state="destroyed")

    # -- pause, lifetime, labels ---------------------------------------------------

    async def _power(self, sandbox_id: str, action: str) -> None:
        op = await self._json(
            "POST",
            f"/screens/{sandbox_id}/{action}",
            headers={"Idempotency-Key": f"sps-{action}-{sandbox_id}-{time.time_ns()}"},
        )
        if not isinstance(op.get("id"), str):
            raise SpsError("provider_error", "Kubi named no operation", outcome="unknown")
        await self._wait_operation(op["id"])

    async def pause(self, sandbox_id: str) -> Sandbox | None:
        """Kubi's stop: the disk stays, processes end. A disposable screen stopped 7 days is deleted."""
        screen = await self._screen(sandbox_id)
        if screen.get("state") in _STOPPED:
            return None
        await self._power(sandbox_id, "stop")
        return None

    async def resume(
        self, sandbox_id: str, *, lifetime_seconds: int | None = None
    ) -> Sandbox | None:
        if lifetime_seconds is not None:
            raise SpsError(
                "unsupported", "resume.lifetime is not offered; extend the lifetime after it"
            )
        screen = await self._screen(sandbox_id)
        if screen.get("state") in _RUNNING:
            return None
        await self._power(sandbox_id, "start")
        return None

    async def lifetime_extend(self, sandbox_id: str, seconds: int) -> Sandbox | None:
        if seconds < 0:
            raise SpsError("invalid_request", "seconds is not negative")
        screen = await self._screen(sandbox_id)
        now = datetime.now(UTC)
        want = now + timedelta(seconds=seconds)
        ends = _stamp(screen.get("ends_at"))
        if ends is None or ends >= want:
            return None  # no end time, or it already runs at least that long: never shortened
        if want > _stamp(screen["created_at"]) + timedelta(seconds=MAX_LIFETIME_S):
            raise SpsError("invalid_request", f"A sandbox lives at most {MAX_LIFETIME_S} s")
        await self._json(
            "PATCH",
            f"/screens/{sandbox_id}",
            json={"ends_at": want.isoformat().replace("+00:00", "Z")},
        )
        return None

    async def labels_update(self, sandbox_id: str, labels: Mapping[str, str]) -> Sandbox:
        screen = await self._screen(sandbox_id)
        merged = dict(screen.get("labels") or {})
        for k, v in labels.items():
            if v == "":
                merged.pop(k, None)
            else:
                merged[k] = v
        updated = await self._json("PATCH", f"/screens/{sandbox_id}", json={"labels": merged})
        return self._to_sandbox(updated)

    async def account_capacity(self) -> AccountCapacity:
        me = await self._json("GET", "/me")
        screens = me.get("screens") or {}
        count, cap = screens.get("count"), screens.get("cap")
        concurrency = (
            Concurrency(active=count, limit=cap)
            if isinstance(count, int) and isinstance(cap, int)
            else None
        )
        billing = me.get("billing") or {}
        # Kubi refuses a start on a billing hold or a closing account, and a disposable one on empty credit.
        credit_ok = billing.get("credit_state") != "empty" and billing.get("state") not in _BLOCKED
        templates = me.get("templates") or {}
        used, most = templates.get("count"), templates.get("cap")
        return AccountCapacity(
            as_of=datetime.now(UTC),
            starts=(),
            can_start=(concurrency.active < concurrency.limit and credit_ok)
            if concurrency
            else None,
            paid_overage_enabled=None,
            concurrency=concurrency,
            prepaid=None,
            # Templates are what a Kubi account stores; a screen's own snapshots belong to the screen.
            stored_artifacts=StoredArtifacts(
                used=used if isinstance(used, int) else None,
                limit=most if isinstance(most, int) else None,
            )
            if isinstance(used, int) or isinstance(most, int)
            else None,
        )

    # -- directories -------------------------------------------------------------------

    async def _sh(self, sandbox_id: str, argv: list[str]) -> RunResult:
        return await self.run(
            sandbox_id, RunRequest(argv=argv, timeout_ms=60_000, env={"LC_ALL": "C"})
        )

    async def _sh_err(self, sandbox_id: str, argv: list[str]) -> RunResult:
        """argv with its error messages on stdout too, which the error mapping reads."""
        r = await self._sh(sandbox_id, ["sh", "-c", '"$@" 2>&1', "sps", *argv])
        return RunResult(
            exit_code=r.exit_code, stdout=r.stdout, stderr=(r.stderr or "") + (r.stdout or "")
        )

    @staticmethod
    def _path_error(result: RunResult, path: str) -> SpsError:
        err = result.stderr or ""
        if "Permission denied" in err or "Operation not permitted" in err:
            return SpsError("forbidden", f"{path}: permission denied")
        if "No such file" in err:
            return SpsError("not_found", f"{path}: no such file or directory")
        if (
            "File exists" in err
            or "Not a directory" in err
            or "Is a directory" in err
            or "not empty" in err
        ):
            return SpsError("conflict", err.strip()[:200] or path)
        return SpsError("provider_error", err.strip()[:200] or f"{path}: failed", outcome="unknown")

    async def files_list(
        self, sandbox_id: str, path: str, *, cursor: str | None = None, limit: int = 100
    ) -> DirectoryPage:
        if not 1 <= limit <= LIST_LIMIT:
            raise SpsError("invalid_request", f"limit is 1 to {LIST_LIMIT}")
        start = 0
        if cursor:
            if not cursor.isdigit():
                raise SpsError("invalid_request", "Not a cursor of this provider")
            start = int(cursor)
        # Listed by the command itself, so a link is never followed and a FIFO is `other`, as commands see them.
        script = 'test -d "$1" || { test -e "$1" && echo "Not a directory" >&2 || echo "No such file" >&2; exit 2; }; find "$1" -mindepth 1 -maxdepth 1 -printf "%y %s %f\\0"'
        result = await self._sh(sandbox_id, ["sh", "-c", script, "sps", path])
        if result.stdout_truncated:
            raise SpsError("too_large", f"{path} holds more entries than one listing returns")
        if result.exit_code != 0:
            result = await self._sh_err(sandbox_id, ["sh", "-c", script, "sps", path])
            if "Not a directory" in (result.stderr or ""):
                raise SpsError("invalid_request", f"{path} is not a directory")
            raise self._path_error(result, path)
        kinds = {"d": "directory", "f": "file", "l": "symlink"}
        entries: list[DirectoryEntry] = []
        for item in (result.stdout or "").split("\0"):
            if not item:
                continue
            kind, size, name = item.split(" ", 2)
            entries.append(DirectoryEntry(name=name, type=kinds.get(kind, "other"), size=int(size)))
        entries.sort(key=lambda e: e.name.encode())
        chunk = entries[start : start + limit]
        nxt = str(start + limit) if start + limit < len(entries) else None
        return DirectoryPage(entries=chunk, next_cursor=nxt)

    async def files_mkdir(self, sandbox_id: str, path: str, *, parents: bool = False) -> None:
        # A directory already there is a success, with or without parents; a file in the way is a conflict.
        script = (
            'test -d "$1" && ! test -L "$1" && exit 0; exec mkdir "$2" -- "$1"'
            if parents
            else 'test -d "$1" && ! test -L "$1" && exit 0; exec mkdir -- "$1"'
        )
        result = await self._sh_err(sandbox_id, ["sh", "-c", script, "sps", path, "-p"])
        if result.exit_code != 0:
            raise self._path_error(result, path)

    async def files_remove(self, sandbox_id: str, path: str, *, recursive: bool = False) -> None:
        if path.rstrip("/") == "":
            raise SpsError("invalid_request", "The root directory is never removed")
        # A link is removed itself, never its target; a directory with entries needs recursive.
        script = (
            'test -e "$1" || test -L "$1" || { echo "No such file" >&2; exit 2; }; '
            'if test -d "$1" && ! test -L "$1"; then if test "$2" = r; then exec rm -rf -- "$1"; '
            'else exec rmdir -- "$1"; fi; else exec rm -f -- "$1"; fi'
        )
        result = await self._sh_err(
            sandbox_id, ["sh", "-c", script, "sps", path, "r" if recursive else "-"]
        )
        if result.exit_code != 0:
            error = self._path_error(result, path)
            if recursive and error.code != "not_found":
                # rm -rf may have removed part of the tree before it failed.
                raise SpsError("provider_error", error.message, outcome="unknown")
            raise error

    async def files_exists(self, sandbox_id: str, path: str) -> PathInfo:
        result = await self._sh_err(sandbox_id, ["stat", "-c", "%F", "--", path])
        if result.exit_code != 0:
            err = result.stderr or ""
            if "No such file" in err or "Not a directory" in err:
                return PathInfo(exists=False, type=None)
            raise self._path_error(result, path)
        kind = (result.stdout or "").strip()
        mapped = (
            "directory"
            if kind == "directory"
            else "symlink"
            if kind == "symbolic link"
            else "file"
            if kind.startswith("regular")
            else "other"
        )
        return PathInfo(exists=True, type=mapped)

    async def process_cancel(self, sandbox_id: str, process_id: str) -> None:
        await self._screen(sandbox_id)
        try:
            await self._req(
                "POST", f"/screens/{sandbox_id}/exec/{process_id}/kill", json={"signal": "KILL"}
            )
        except SpsError as error:
            if error.code not in ("not_found", "conflict"):
                raise

    # -- commands -----------------------------------------------------------------

    async def _argv(
        self, sandbox_id: str, argv: list[str], env: Mapping[str, str]
    ) -> tuple[list[str], dict[str, str], bytes | None]:
        """argv as Kubi runs it: unchanged, or after sourcing the create-time env file, with the
        call's own env exported after it so the call wins. Past what one exec call takes, the
        third item is a launcher file holding the env and argv, each item ending in NUL."""
        _check_env(env)
        if any("\0" in item for item in argv):
            raise SpsError("invalid_request", "An argv item holds a NUL byte")
        has_env = self._ours.get(sandbox_id)
        if has_env is None:
            screen = await self._screen(sandbox_id)
            if screen.get("state") not in _RUNNING:
                raise SpsError("conflict", f"Sandbox {sandbox_id} is {screen.get('state')}")
            has_env = self._ours[sandbox_id]
        pairs = [f"{k}={v}" for k, v in env.items()]
        if not has_env and _exec_fits(argv, env):
            return argv, dict(env), None
        script = (
            f'. {ENV_PATH}; n=$1; shift; while [ "$n" -gt 0 ]; do export "$1"; shift; '
            'n=$((n - 1)); done; exec "$@"'
        )
        wrapped = ["/bin/sh", "-c", script, "sps", str(len(pairs)), *pairs, *argv]
        if has_env and _exec_fits(wrapped, {}):
            return wrapped, {}, None
        items = ["1" if has_env else "0", str(len(pairs)), *pairs, *argv]
        return [], {}, b"".join(item.encode() + b"\0" for item in items)

    async def _start(
        self,
        sandbox_id: str,
        argv: list[str],
        cwd: str | None,
        env: Mapping[str, str],
        timeout_s: int,
        wait_s: int,
    ) -> dict[str, Any]:
        if not argv:
            raise SpsError("invalid_request", "argv is empty")
        full, call_env, launcher = await self._argv(sandbox_id, argv, env)
        if cwd is not None:
            probe = await self._json(
                "POST",
                f"/screens/{sandbox_id}/exec",
                json={"argv": ["test", "-d", cwd], "cwd": "/", "timeout_s": 30, "wait_s": 25},
            )
            if probe.get("exit_code") != 0:
                raise SpsError("not_found", f"No such directory: {cwd}")
        if launcher is not None:
            # The launcher reads the file, deletes it, and execs the argv with its env.
            path = f"/tmp/.sps-{uuid.uuid4().hex}"
            await self._req(
                "PUT",
                f"/screens/{sandbox_id}/files",
                params={"path": path, "mode": "0600"},
                content=launcher,
                headers={"Content-Type": "application/octet-stream"},
            )
            full = ["/bin/bash", "-c", _LAUNCHER, "sps", path]
        body: dict[str, Any] = {
            "argv": full,
            "cwd": cwd or HOME,
            "timeout_s": timeout_s,
            "wait_s": wait_s,
            "max_bytes": PAGE_BYTES,
        }
        if call_env:
            body["env"] = call_env
        return await self._json(
            "POST",
            f"/screens/{sandbox_id}/exec",
            json=body,
            timeout=httpx.Timeout(MAX_WAIT_S + 35, connect=10.0),
        )

    async def _poll(self, sandbox_id: str, exec_id: str, **params: Any) -> dict[str, Any]:
        return await self._json(
            "GET",
            f"/screens/{sandbox_id}/exec/{exec_id}",
            params={"max_bytes": PAGE_BYTES, **params},
            timeout=httpx.Timeout(MAX_WAIT_S + 35, connect=10.0),
        )

    async def _read_all(
        self, sandbox_id: str, e: dict[str, Any], stream: str, limit: int
    ) -> tuple[str, bool, bool]:
        """One stream's output from offset 0 up to limit bytes: text, truncated, head lost."""
        total = int(e.get(f"{stream}_bytes") or 0)
        text, offset, lost = (
            e.get(stream, ""),
            int(e.get(f"{stream}_next") or 0),
            bool(e.get("output_dropped")),
        )
        if lost:
            text, offset = "", 0
        while offset < min(total, limit):
            other = "stderr" if stream == "stdout" else "stdout"
            page = await self._poll(
                sandbox_id,
                e["id"],
                wait_s=0,
                **{f"{stream}_from": offset, f"{other}_from": 1 << 40},
                max_bytes=min(PAGE_BYTES, limit - offset) if limit > offset else 1,
            )
            if page.get("output_dropped"):
                # The reply starts at the oldest byte Kubi kept, not where it was asked.
                lost = True
            nxt = int(page.get(f"{stream}_next") or offset)
            if nxt <= offset:
                break
            text += page.get(stream, "")
            offset = nxt
        encoded = text.encode()
        truncated = total > limit or len(encoded) > limit
        if len(encoded) > limit:
            text = encoded[:limit].decode("utf-8", "ignore")
        return text, truncated, lost

    async def run(self, sandbox_id: str, request: RunRequest) -> RunResult:
        if request.user is not None:
            raise SpsError("unsupported", "Kubi does not claim user_selection")
        if request.output != "text":
            raise SpsError("unsupported", "Kubi does not claim run.base64")
        limit = request.output_limit_bytes
        if not 0 <= limit <= LIMITS.output_bytes:
            raise SpsError("invalid_request", f"output_limit_bytes over {LIMITS.output_bytes}")
        if not 1 <= request.timeout_ms <= LIMITS.run_timeout_ms:
            raise SpsError("invalid_request", f"timeout_ms is 1 to {LIMITS.run_timeout_ms}")
        timeout_s = max(1, math.ceil(request.timeout_ms / 1000))
        e = await self._start(
            sandbox_id, list(request.argv), request.cwd, request.env, timeout_s, MAX_WAIT_S
        )
        deadline = time.monotonic() + timeout_s + 120
        while e.get("status") == "running":
            if time.monotonic() > deadline:
                raise SpsError("timeout", "The command did not end in time", outcome="unknown")
            e = await self._poll(
                sandbox_id,
                e["id"],
                wait_s=MAX_WAIT_S,
                until="exit",
                stdout_from=1 << 40,
                stderr_from=1 << 40,
            )
            e["stdout"], e["stderr"] = "", ""
            e["stdout_next"], e["stderr_next"] = 0, 0
        if e.get("status") == "lost":
            raise SpsError(
                "provider_error", "The screen restarted during the command", outcome="unknown"
            )
        for stream in (
            "stdout",
            "stderr",
        ):  # each stream read from its own start when the reply holds none of it
            if not e.get(f"{stream}_next"):
                e[stream], e[f"{stream}_next"] = "", 0
        out, out_cut, out_lost = await self._read_all(sandbox_id, e, "stdout", limit)
        err, err_cut, err_lost = await self._read_all(sandbox_id, e, "stderr", limit)
        if out_lost or err_lost:
            # The command ran, but Kubi kept only the last 16 MiB of a stream (1 MiB on a busy
            # screen), so its first bytes are gone: never a caller's fault, and never safe to rerun.
            raise SpsError(
                "provider_error",
                "The command ran, but its output's start fell out of what Kubi keeps; "
                "send its output to a file and read the file",
                outcome="unknown",
            )
        timed_out = e.get("status") == "timed_out"
        return RunResult(
            exit_code=None if timed_out else _exit_code(e),
            stdout=out,
            stderr=err,
            stdout_truncated=out_cut,
            stderr_truncated=err_cut,
            timed_out=timed_out,
        )

    async def process_start(self, sandbox_id: str, request: ProcessStartRequest) -> Process:
        if request.stdin:
            raise SpsError("unsupported", "Kubi processes take no stdin")
        if request.user is not None:
            raise SpsError("unsupported", "Kubi does not claim user_selection")
        e = await self._start(sandbox_id, list(request.argv), request.cwd, request.env, 0, 0)
        return Process(
            id=e["id"],
            sandbox_id=sandbox_id,
            started_at=_stamp(e.get("started_at")) or datetime.now(UTC),
        )

    async def process_output(
        self, sandbox_id: str, process_id: str, *, cursor: str | None = None, wait_ms: int = 0
    ) -> OutputPage:
        out_from, err_from = 0, 0
        if cursor:
            try:
                a, b = cursor.split(".")
                out_from, err_from = int(a), int(b)
            except ValueError:
                raise SpsError("invalid_request", "Not a cursor of this provider") from None
        if not 0 <= wait_ms <= LIMITS.wait_ms:
            raise SpsError("invalid_request", f"wait_ms is 0 to {LIMITS.wait_ms}")
        await self._screen(sandbox_id)
        deadline = time.monotonic() + wait_ms / 1000
        while True:
            left = max(0, deadline - time.monotonic())
            e = await self._poll(
                sandbox_id,
                process_id,
                wait_s=min(MAX_WAIT_S, int(left)),
                until="output",
                stdout_from=out_from,
                stderr_from=err_from,
            )
            done = e.get("status") in _ENDED or e.get("status") == "lost"
            if e.get("stdout") or e.get("stderr") or done or left < 1:
                break
        if e.get("status") == "lost":
            raise SpsError(
                "provider_error", "The screen restarted during the process", outcome="unknown"
            )
        chunks = [OutputChunk(s, e[s]) for s in ("stdout", "stderr") if e.get(s)]
        nxt_out = int(e.get("stdout_next") or out_from)
        nxt_err = int(e.get("stderr_next") or err_from)
        # Unread output left: the process has not finished being read, even if it exited.
        more = nxt_out < int(e.get("stdout_bytes") or 0) or nxt_err < int(
            e.get("stderr_bytes") or 0
        )
        exited = done and not more
        return OutputPage(
            chunks=chunks,
            next_cursor=f"{nxt_out}.{nxt_err}",
            gap=bool(e.get("output_dropped")),
            stdout_closed=exited,
            stderr_closed=exited,
            state="exited" if exited else "running",
            exit_code=_exit_code(e) if exited else None,
        )

    # -- files ----------------------------------------------------------------------

    async def files_read(self, sandbox_id: str, path: str) -> FileStream:
        await self._screen(sandbox_id)
        ctx = self._http.stream(
            "GET",
            f"/screens/{sandbox_id}/files",
            params={"path": path},
            timeout=httpx.Timeout(None, connect=10.0, read=120.0),
        )
        try:
            resp = await ctx.__aenter__()
        except httpx.TimeoutException:
            raise SpsError("timeout", "Kubi did not answer in time", outcome="unknown") from None
        except httpx.HTTPError:
            raise SpsError("unavailable", "Kubi is unreachable", outcome="unknown") from None
        if resp.status_code >= 400:
            await resp.aread()
            await ctx.__aexit__(None, None, None)
            raise self._error(resp)
        length = resp.headers.get("content-length")
        size = int(length) if length else None

        async def chunks() -> AsyncIterator[bytes]:
            n = 0
            try:
                async for part in resp.aiter_bytes(1 << 16):
                    n += len(part)
                    yield part
            except httpx.HTTPError:
                raise SpsError(
                    "provider_error", "The download broke off", outcome="unknown"
                ) from None
            finally:
                await ctx.__aexit__(None, None, None)
            if size is not None and n != size:
                raise SpsError("provider_error", "The download broke off", outcome="unknown")

        return FileStream(size=size, chunks=chunks())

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
            raise SpsError("unsupported", "Kubi does not claim user_selection")
        if size > LIMITS.file_bytes:
            raise SpsError("too_large", f"Files are up to {LIMITS.file_bytes} bytes")
        await self._screen(sandbox_id)
        try:
            resp = await self._req(
                "PUT",
                f"/screens/{sandbox_id}/files",
                params={"path": path},
                content=data,
                headers={"Content-Length": str(size), "Content-Type": "application/octet-stream"},
                timeout=httpx.Timeout(None, connect=10.0, read=300.0),
            )
        except SpsError as error:
            # Kubi refuses a write onto a directory, changing nothing, but not with its own code.
            if error.code not in _PROVIDER_FAULT:
                raise
            try:
                is_dir = (await self._sh(sandbox_id, ["test", "-d", path])).exit_code == 0
            except SpsError:
                raise error from None  # the probe failed: the write's own outcome stands
            if is_dir:
                raise SpsError("invalid_request", f"{path} is a directory") from None
            raise
        body = resp.json()
        return FileInfo(path=body.get("path", path), size=int(body.get("size_bytes", size)))

    # -- cost -------------------------------------------------------------------------

    async def _spend(self, sandbox_id: str) -> dict[str, Any] | None:
        try:
            return await self._json("GET", f"/screens/{sandbox_id}/spend")
        except SpsError as error:
            if error.code == "not_found":
                return None
            raise

    async def cost(self, sandbox_id: str, *, created_at: datetime | None = None) -> Cost:
        spend = await self._spend(sandbox_id)
        if spend is None or not str(spend.get("name", "")).startswith(NAME_PREFIX):
            raise SpsError("not_found", f"No sandbox {sandbox_id}")
        lines = []
        for h in spend.get("hours") or []:
            start = _stamp(h.get("hour")) if isinstance(h, dict) else None
            if start is None or h.get("charged_usd") is None or h.get("running_s") is None:
                raise SpsError(
                    "provider_error", "Kubi's spend record is malformed", outcome="unknown"
                )
            lines.append(
                CostLine(
                    "machine",
                    Decimal(str(h["charged_usd"])),
                    Decimal(str(h["running_s"])),
                    "machine_second",
                    start,
                    start + timedelta(hours=1),
                )
            )
        total = sum((line.amount_usd or Decimal(0) for line in lines), Decimal(0))
        final = bool(spend.get("final"))
        if not lines:
            lines = [CostLine("machine", Decimal(0), Decimal(0), "machine_second")] if final else []
        return Cost(
            sandbox_id=sandbox_id,
            status="final" if final else "accruing",
            total_usd=total if lines else None,
            source="reported",
            lines=tuple(lines),
            as_of=_stamp(spend.get("as_of")) or datetime.now(UTC),
        )

    async def aclose(self) -> None:
        await self._http.aclose()
