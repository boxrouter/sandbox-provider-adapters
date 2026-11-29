# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: Apache-2.0
"""The template adapter: an SPS `Provider` over Example Cloud (`template/fake_cloud/`).

Example Cloud's API is deliberately not shaped like the standard, so each method shows a real
translation; a comment above it names the Example Cloud call it maps. Example Cloud returns no
labels or sizes on a machine, so the adapter keeps them in a JSON file inside the machine
(`META_PATH`); a provider whose API stores machine metadata would read that instead. Example
Cloud lists only running machines, so a replayed create is found only while the first machine runs.

Snapshots map to Example Cloud's images: `docker commit` of a machine, listed, described and
deleted through `/images`, with usage records of each image's size. A restore is a machine created
from an image. An image's labels are kept as a JSON tag, because image tags cannot hold every key.

Prepared images (section 19, which SPS 1.2 requires on every Linux class) map to Example Cloud's
built images: `POST /images` pulls a public OCI image at its digest and applies the settings the
caller resolved (environment, directory, user). They carry the tag `sps.kind=prepared`, which keeps
them apart from snapshots. A create that names `{"provider_artifact": "<id>"}` starts a machine
from one.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterable, AsyncIterator, Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import httpx
import websockets.asyncio.client
import websockets.exceptions
from sandbox_provider_spec.v1 import (
    ERROR_TABLE,
    Cost,
    CostLine,
    CreateRequest,
    DestroyResult,
    DirectoryEntry,
    DirectoryPage,
    Discovery,
    DockerfileSource,
    EntryType,
    FileInfo,
    FileStream,
    ImageDeleteResult,
    ImagePage,
    ImageRequest,
    OciSource,
    OutputChunk,
    OutputPage,
    PathInfo,
    PreparedImage,
    Process,
    ProcessStartRequest,
    Provider,
    RunRequest,
    RunResult,
    Sandbox,
    SandboxPage,
    Size,
    Snapshot,
    SnapshotDeleteResult,
    SnapshotPage,
    SnapshotRequest,
    SpsError,
    Terminal,
    TerminalRequest,
)

from sps_provider_example.create_spec import (
    fingerprint,
    image_fingerprint,
    plan_create,
    snapshot_fingerprint,
)
from sps_provider_example.facts import (
    CLASS,
    HOURS_PER_MONTH,
    IMAGE,
    KIND_PREPARED,
    LIMITS,
    LIST_LIMIT,
    MAX_RUN_S,
    MAX_WAIT_S,
    META_PATH,
    REGION,
    TAG_BODY,
    TAG_IDEM,
    TAG_KIND,
    TAG_LABEL,
    TAG_LABELS,
    build_discovery,
)

_ENTRY_TYPES: dict[str, EntryType] = {
    "file": "file",
    "dir": "directory",
    "link": "symlink",
    "other": "other",
}


def _stamp(text: str) -> datetime:
    return datetime.fromisoformat(text)


def _prepared(image: Mapping[str, Any]) -> bool:
    """Whether an Example Cloud image is a prepared image, not a snapshot."""
    return bool(image["tags"].get(TAG_KIND) == KIND_PREPARED)


def _pull_reference(source: OciSource) -> str:
    """The image at the caller's digest: a tag in the reference names nothing once the digest
    does, so it is dropped."""
    name = source.oci.split("@", 1)[0]
    head, _, last = name.rpartition("/")
    if ":" in last:
        name = f"{head}/{last.split(':', 1)[0]}" if head else last.split(":", 1)[0]
    return f"{name}@{source.digest}"


# Opens the WebSocket of an Example Cloud terminal; a test replaces it with a stand-in.
Connect = Callable[[str, Mapping[str, str]], Any]


async def _connect(url: str, headers: Mapping[str, str]) -> Any:
    try:
        return await websockets.asyncio.client.connect(
            url, additional_headers=dict(headers), proxy=None, compression=None, max_size=1 << 20
        )
    except (websockets.exceptions.WebSocketException, OSError):
        raise SpsError("unavailable", "Example Cloud's terminal is unreachable") from None


class ExampleTerminal(Terminal):
    """A terminal on Example Cloud's own WebSocket: its binary frames are the terminal's bytes
    in both directions, and a text frame `{"exit": <code or null>}` says that the program is
    over. A resize is a separate HTTP call, so the adapter keeps the HTTP client's route."""

    def __init__(self, socket: Any, resize: Callable[[int, int], Any]) -> None:
        self._socket = socket
        self._resize = resize
        self.exit_code: int | None = None

    async def write(self, data: bytes) -> None:
        try:
            await self._socket.send(data)
        except websockets.exceptions.ConnectionClosed:
            raise SpsError("unavailable", "The terminal connection is closed") from None

    async def resize(self, columns: int, rows: int) -> None:
        await self._resize(columns, rows)

    async def output(self) -> AsyncIterator[bytes]:
        try:
            async for frame in self._socket:
                if isinstance(frame, bytes):
                    yield frame
                    continue
                code = json.loads(frame).get("exit")
                self.exit_code = code if isinstance(code, int) else None
                return
        except websockets.exceptions.ConnectionClosedOK:
            return
        except websockets.exceptions.ConnectionClosedError:
            raise SpsError(
                "provider_error", "The terminal connection failed", outcome="unknown"
            ) from None

    async def close(self) -> None:
        # Closing the connection ends the program: Example Cloud hangs up on its process group.
        try:
            await self._socket.close()
        except (websockets.exceptions.WebSocketException, OSError):
            pass


class ExampleProvider(Provider):
    """A provider of SPS 1.2 over Example Cloud's machine API."""

    def __init__(
        self,
        credentials: Mapping[str, str],
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        connect: Connect = _connect,
    ) -> None:
        super().__init__(credentials)
        self._connect = connect
        endpoint = self.credentials.get("endpoint", "https://api.example.test")
        self._http = httpx.AsyncClient(
            base_url=endpoint.rstrip("/"),
            headers={"X-Api-Key": self.credentials["api_key"]},
            transport=transport,
            timeout=httpx.Timeout(60.0, connect=10.0),
        )
        # Create replays this process has answered: key → (body fingerprint, sandbox).
        # Example Cloud's machine list drops machines that have ended, so a replay after the
        # first sandbox ended cannot be found by tag; the adapter keeps its own record.
        self._replays: dict[str, tuple[str, Sandbox]] = {}

    # -- transport ------------------------------------------------------------

    @staticmethod
    def _check(resp: httpx.Response) -> None:
        """Map an Example Cloud error body to an `SpsError`; a provider fault is `unknown`."""
        if resp.status_code < 400:
            return
        try:
            body = resp.json()["error"]
            code, message = body["code"], body["message"]
            if code not in ERROR_TABLE:
                raise KeyError(code)
        except (ValueError, KeyError, TypeError):
            raise SpsError(
                "provider_error",
                f"Example Cloud answered HTTP {resp.status_code}",
                outcome="unknown",
            ) from None
        raise SpsError(
            code,
            message[:1024],
            outcome="unknown" if ERROR_TABLE[code][1] == "provider" else "failed",
        )

    async def _req(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        try:
            resp = await self._http.request(method, path, **kwargs)
        except httpx.TimeoutException:
            raise SpsError("timeout", "Example Cloud did not answer", outcome="unknown") from None
        except httpx.HTTPError:
            raise SpsError(
                "unavailable", "Example Cloud is unreachable", outcome="unknown"
            ) from None
        self._check(resp)
        return resp

    async def _json(self, method: str, path: str, **kwargs: Any) -> Any:
        return (await self._req(method, path, **kwargs)).json()

    async def _machines(self, *tags: tuple[str, str], **params: Any) -> dict[str, Any]:
        query: list[tuple[str, str]] = [("tag", f"{k}:{v}") for k, v in tags]
        query += [(k, str(v)) for k, v in params.items()]
        return await self._json("GET", "/machines", params=query)

    async def _read_meta(self, machine_id: str) -> dict[str, Any] | None:
        try:
            resp = await self._req("GET", f"/machines/{machine_id}/fs", params={"path": META_PATH})
        except SpsError as error:
            if error.code == "not_found":
                return None
            raise
        return json.loads(resp.content)

    async def _to_sandbox(self, machine: dict[str, Any]) -> Sandbox:
        mid = machine["machine_id"]
        meta = await self._read_meta(mid)
        image = IMAGE
        if meta is not None:
            size = Size(cpu=meta["size"]["cpu"], memory_mib=meta["size"]["memory_mib"])
            labels = dict(meta["labels"])
            image = meta.get("image", IMAGE)
        else:
            # The meta file is gone with the container; usage records outlive it.
            usage = await self._json("GET", f"/machines/{mid}/usage")
            size = Size(cpu=usage["cpu"], memory_mib=usage["memory_mb"])
            labels = {}
        ends = _stamp(machine["expires"]) if machine.get("expires") else None
        return Sandbox(
            id=mid,
            sandbox_class=CLASS,
            state="running" if machine["status"] == "running" else "destroyed",
            size=size,
            region=REGION,
            image=image,
            labels=labels,
            created_at=_stamp(machine["created"]),
            ends_at=ends,
            at_end="destroyed" if ends else None,
        )

    # -- operations ------------------------------------------------------------

    async def discovery(self) -> Discovery:
        # No Example Cloud call returns these facts; listing machines proves the key.
        await self._machines(limit=1)
        return build_discovery(provider_id=self.provider_id, provider_name=self.name)

    async def create(self, request: CreateRequest, *, idempotency_key: str) -> Sandbox:
        # GET /machines?tag=sps.idem:<key> finds a replay, then POST /machines.
        # A provider with unique names would instead send the key as the name at
        # no extra call: `POST /machines {name: idempotency_key, ...}` and map
        # the API's name-conflict error to the replay path.
        # A restore is the same call with `image_id`: the machine starts from the saved files.
        snapshot_size = None
        if request.snapshot is not None:
            if request.image is not None:
                raise SpsError("invalid_request", "A restore names no image")
            snapshot_size = (await self.snapshot_get(request.snapshot)).size
        spec, meta = plan_create(request, snapshot_size)
        spec["tags"].update({TAG_IDEM: idempotency_key, TAG_BODY: fingerprint(request)})
        replay = self._replays.get(idempotency_key)
        if replay is None:
            page = await self._machines((TAG_IDEM, idempotency_key), limit=1)
            if page["machines"]:
                same = await self._machines(
                    (TAG_IDEM, idempotency_key), (TAG_BODY, spec["tags"][TAG_BODY]), limit=1
                )
                if not same["machines"]:
                    raise SpsError("conflict", "Idempotency-Key was used with a different body")
                replay = (spec["tags"][TAG_BODY], await self._to_sandbox(same["machines"][0]))
                self._replays[idempotency_key] = replay
        if replay is not None:
            if replay[0] != spec["tags"][TAG_BODY]:
                raise SpsError("conflict", "Idempotency-Key was used with a different body")
            try:
                # A fresh read reports the first sandbox's state now, which may be `destroyed`.
                return await self.get(replay[1].id)
            except SpsError as error:
                if error.code != "not_found":
                    raise
                return replay[1]
        machine = await self._json("POST", "/machines", json=spec)
        try:
            raw = json.dumps(meta).encode()
            await self._req(
                "PUT",
                f"/machines/{machine['machine_id']}/fs",
                params={"path": META_PATH},
                content=raw,
                headers={"Content-Length": str(len(raw))},
            )
        except SpsError as error:
            if error.code != "not_found":
                raise
        sandbox = await self._to_sandbox(machine)
        self._replays[idempotency_key] = (spec["tags"][TAG_BODY], sandbox)
        return sandbox

    async def get(self, sandbox_id: str) -> Sandbox:
        # GET /machines/{id}, with the meta file (or the usage record) for the rest.
        return await self._to_sandbox(await self._json("GET", f"/machines/{sandbox_id}"))

    async def list(
        self,
        *,
        labels: Mapping[str, str] | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> SandboxPage:
        # GET /machines?tag=l.<k>:<v>&page_token= filters on the server where a
        # label fits a tag; "/" keys never became tags and are checked locally.
        tags: list[tuple[str, str]] = []
        local: dict[str, str] = {}
        for key, value in dict(labels or {}).items():
            if "/" in key:
                local[key] = value
            else:
                tags.append((f"{TAG_LABEL}{key}", value))
        params: dict[str, Any] = {"limit": min(limit, LIST_LIMIT)}
        if cursor:
            params["page_token"] = cursor
        page = await self._machines(*tags, **params)
        boxes = [await self._to_sandbox(item) for item in page["machines"]]
        if local:
            boxes = [b for b in boxes if all(b.labels.get(k) == v for k, v in local.items())]
        return SandboxPage(sandboxes=boxes, next_cursor=page["next_page_token"])

    async def destroy(self, sandbox_id: str) -> DestroyResult:
        # DELETE /machines/{id}; usage records outlive the machine, so cost stays readable.
        await self._req("DELETE", f"/machines/{sandbox_id}")
        return DestroyResult(sandbox_id=sandbox_id, state="destroyed")

    async def run(self, sandbox_id: str, request: RunRequest) -> RunResult:
        # POST /machines/{id}/exec. A missing workdir is a generic failure there,
        # so a cwd is probed first to give the standard's not_found.
        if request.user is not None:
            raise SpsError("unsupported", "Example Cloud runs every command as root")
        if request.output != "text":
            raise SpsError("unsupported", "Example Cloud reports exec output as text")
        if request.cwd is not None:
            probe = [
                "python3",
                "-c",
                "import os,sys;sys.exit(not os.path.isdir(sys.argv[1]))",
                request.cwd,
            ]
            check = {"cmd": probe, "timeout_s": 30}
            if (await self._json("POST", f"/machines/{sandbox_id}/exec", json=check))["code"]:
                raise SpsError("not_found", f"No such directory: {request.cwd}")
        body: dict[str, Any] = {
            "cmd": list(request.argv),
            "env": dict(request.env),
            "timeout_s": request.timeout_ms / 1000,
        }
        if request.cwd is not None:
            body["dir"] = request.cwd
        res = await self._json(
            "POST",
            f"/machines/{sandbox_id}/exec",
            json=body,
            timeout=httpx.Timeout(min(body["timeout_s"], MAX_RUN_S) + 60, connect=10.0),
        )
        limit = request.output_limit_bytes
        if not 0 <= limit <= LIMITS.output_bytes:
            raise SpsError("invalid_request", f"output_limit_bytes over {LIMITS.output_bytes}")
        out, err = res["out"].encode(), res["err"].encode()
        return RunResult(
            exit_code=None if res["killed"] else res["code"],
            stdout=out[:limit].decode("utf-8", "replace"),
            stderr=err[:limit].decode("utf-8", "replace"),
            stdout_truncated=len(out) > limit,
            stderr_truncated=len(err) > limit,
            timed_out=bool(res["killed"]),
        )

    async def files_read(self, sandbox_id: str, path: str) -> FileStream:
        # GET /machines/{id}/fs?path= streams the raw bytes.
        ctx = self._http.stream("GET", f"/machines/{sandbox_id}/fs", params={"path": path})
        resp = await ctx.__aenter__()
        if resp.status_code >= 400:
            await resp.aread()
            await ctx.__aexit__(None, None, None)
            self._check(resp)

        async def chunks() -> AsyncIterator[bytes]:
            try:
                async for part in resp.aiter_bytes(1 << 16):
                    yield part
            finally:
                await ctx.__aexit__(None, None, None)

        length = resp.headers.get("content-length")
        return FileStream(size=int(length) if length else None, chunks=chunks())

    async def files_write(
        self,
        sandbox_id: str,
        path: str,
        data: AsyncIterable[bytes],
        *,
        size: int,
        user: str | None = None,
    ) -> FileInfo:
        # PUT /machines/{id}/fs?path= streams the body with the declared length.
        if user is not None:
            raise SpsError("unsupported", "Example Cloud writes files as root")
        resp = await self._req(
            "PUT",
            f"/machines/{sandbox_id}/fs",
            params={"path": path},
            content=data,
            headers={"Content-Length": str(size)},
            timeout=httpx.Timeout(None, connect=10.0),
        )
        return FileInfo(path=resp.json()["path"], size=resp.json()["size"])

    # The four directory operations (no gate). Example Cloud's own calls: GET fs?op=ls (a page
    # that carries the last name as `after` when more follow), GET fs/stat, POST fs/mkdir and
    # POST fs/rm, each run by Example Cloud inside the machine. Its kinds are file, dir, link
    # and other.

    async def files_list(
        self, sandbox_id: str, path: str, *, cursor: str | None = None, limit: int = 100
    ) -> DirectoryPage:
        if not 1 <= limit <= LIST_LIMIT:
            raise SpsError("invalid_request", f"limit must be 1 to {LIST_LIMIT}")
        params = {"op": "ls", "path": path, "max": limit}
        if cursor:
            params["after"] = cursor
        page = await self._json("GET", f"/machines/{sandbox_id}/fs", params=params)
        entries = tuple(
            DirectoryEntry(item["name"], _ENTRY_TYPES[item["kind"]], item["bytes"])
            for item in page["items"]
        )
        return DirectoryPage(entries=entries, next_cursor=page["after"])

    async def files_mkdir(self, sandbox_id: str, path: str, *, parents: bool = False) -> None:
        await self._json(
            "POST",
            f"/machines/{sandbox_id}/fs/mkdir",
            json={"path": path, "parents": parents},
        )

    async def files_remove(self, sandbox_id: str, path: str, *, recursive: bool = False) -> None:
        # A removal that fails part way is a provider fault, which `_check` marks `unknown`.
        await self._json(
            "POST",
            f"/machines/{sandbox_id}/fs/rm",
            json={"path": path, "recursive": recursive},
        )

    async def files_exists(self, sandbox_id: str, path: str) -> PathInfo:
        found = await self._json("GET", f"/machines/{sandbox_id}/fs/stat", params={"path": path})
        if not found["found"]:
            return PathInfo(exists=False, type=None)
        return PathInfo(exists=True, type=_ENTRY_TYPES[found["kind"]])

    async def process_start(self, sandbox_id: str, request: ProcessStartRequest) -> Process:
        # POST /machines/{id}/jobs; a job is a detached exec with a retained log.
        if request.stdin:
            raise SpsError("unsupported", "Example Cloud jobs take no stdin")
        if request.user is not None:
            raise SpsError("unsupported", "Example Cloud runs every process as root")
        body: dict[str, Any] = {"cmd": list(request.argv), "env": dict(request.env)}
        if request.cwd is not None:
            body["dir"] = request.cwd
        job = await self._json("POST", f"/machines/{sandbox_id}/jobs", json=body)
        return Process(id=job["job_id"], sandbox_id=sandbox_id, started_at=datetime.now(UTC))

    async def process_output(
        self, sandbox_id: str, process_id: str, *, cursor: str | None = None, wait_ms: int = 0
    ) -> OutputPage:
        # GET /machines/{id}/jobs/{job}/log?offset=&wait= long-polls the retained log.
        params: dict[str, Any] = {"wait": min(wait_ms / 1000, MAX_WAIT_S)}
        if cursor:
            params["offset"] = cursor
        log = await self._json(
            "GET",
            f"/machines/{sandbox_id}/jobs/{process_id}/log",
            params=params,
            timeout=httpx.Timeout(MAX_WAIT_S + 30, connect=10.0),
        )
        chunks = [
            OutputChunk(s, log[k]) for s, k in (("stdout", "out"), ("stderr", "err")) if log[k]
        ]
        # The log keeps only the newest window; the server never says where it
        # starts, so a discarded span shows as a shorter answer than requested.
        gap = False
        if cursor:
            req_out, req_err = (int(part) for part in cursor.split("."))
            end_out, end_err = (int(part) for part in log["offset"].split("."))
            gap = (
                len(log["out"].encode()) < end_out - req_out
                or len(log["err"].encode()) < end_err - req_err
            )
        done = bool(log["done"])
        return OutputPage(
            chunks=chunks,
            next_cursor=log["offset"],
            gap=gap,
            stdout_closed=done,
            stderr_closed=done,
            state="exited" if done else "running",
            exit_code=log["code"] if done else None,
        )

    async def cost(self, sandbox_id: str, *, created_at: datetime | None = None) -> Cost:
        # GET /machines/{id}/usage. The lines carry quantities from Example Cloud's record and no
        # amount: whoever bills from them prices them (the router, from the list prices).
        # `created_at` is only a lookup hint, and the usage record states the start itself.
        usage = await self._json("GET", f"/machines/{sandbox_id}/usage")
        # `as_of` is when Example Cloud read its record, by its own clock; a running machine
        # counts up to it, and the line stays open (`end` null) until the machine ends.
        as_of = _stamp(usage["as_of"])
        start = _stamp(usage["started"])
        end = _stamp(usage["ended"]) if usage["ended"] else None
        seconds = Decimal(str(max(((end or as_of) - start).total_seconds(), 0.0)))
        cpu_q = Decimal(str(usage["cpu"])) * seconds
        mem_q = Decimal(str(usage["memory_mb"])) / 1024 * seconds
        lines = (
            CostLine("cpu", None, cpu_q, "vcpu_second", start, end),
            CostLine("memory", None, mem_q, "gib_second", start, end),
        )
        return Cost(
            sandbox_id=sandbox_id,
            status="final" if usage["ended"] else "accruing",
            total_usd=None,
            source="usage",
            lines=lines,
            as_of=as_of,
        )

    # -- snapshots ---------------------------------------------------------------

    @staticmethod
    def _to_snapshot(image: dict[str, Any]) -> Snapshot:
        tags = image["tags"]
        return Snapshot(
            id=image["image_id"],
            sandbox_id=image["machine_id"],
            sandbox_class=CLASS,
            state="ready",
            keeps="files_only",
            size=Size(cpu=image["cpu"], memory_mib=image["memory_mb"]),
            stored_bytes=image["size_bytes"],
            labels=json.loads(tags.get(TAG_LABELS, "{}")),
            created_at=_stamp(image["created"]),
            expires_at=None,
        )

    async def snapshot_create(
        self, sandbox_id: str, request: SnapshotRequest, *, idempotency_key: str
    ) -> Snapshot:
        # GET /images?tag=sps.idem:<key> finds a replay, then POST /machines/{id}/images, which
        # is `docker commit` and returns a ready image. `pause: false` leaves the machine
        # running, which is the `continues` that discovery declares.
        if request.keeps not in (None, "files_only"):
            raise SpsError("unsupported", "Example Cloud keeps files only")
        tags = {
            TAG_IDEM: idempotency_key,
            TAG_BODY: snapshot_fingerprint(sandbox_id, request),
            TAG_LABELS: json.dumps(dict(request.labels), sort_keys=True),
            **{f"{TAG_LABEL}{k}": v for k, v in request.labels.items() if "/" not in k},
        }
        found = await self._json(
            "GET", "/images", params=[("tag", f"{TAG_IDEM}:{idempotency_key}")]
        )
        replays = [item for item in found["images"] if not _prepared(item)]
        if replays:
            image = replays[0]
            if image["tags"].get(TAG_BODY) != tags[TAG_BODY]:
                raise SpsError("conflict", "Idempotency-Key was used with a different body")
            return self._to_snapshot(image)
        image = await self._json(
            "POST",
            f"/machines/{sandbox_id}/images",
            json={"tags": tags, "pause": False},
            timeout=httpx.Timeout(600.0, connect=10.0),
        )
        return self._to_snapshot(image)

    async def snapshot_get(self, snapshot_id: str) -> Snapshot:
        # GET /images/{id}; a deleted image is unknown there, and so is a prepared image here.
        image = await self._json("GET", f"/images/{snapshot_id}")
        if _prepared(image):
            raise SpsError("not_found", f"No snapshot {snapshot_id}")
        return self._to_snapshot(image)

    async def snapshot_list(
        self,
        *,
        labels: Mapping[str, str] | None = None,
        sandbox_id: str | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> SnapshotPage:
        # GET /images?tag=l.<k>:<v>&machine=&page_token=; "/" keys are checked locally.
        query: list[tuple[str, str]] = []
        local: dict[str, str] = {}
        for key, value in dict(labels or {}).items():
            if "/" in key:
                local[key] = value
            else:
                query.append(("tag", f"{TAG_LABEL}{key}:{value}"))
        if sandbox_id is not None:
            query.append(("machine", sandbox_id))
        query.append(("limit", str(min(limit, LIST_LIMIT))))
        if cursor:
            query.append(("page_token", cursor))
        page = await self._json("GET", "/images", params=query)
        found = [self._to_snapshot(item) for item in page["images"] if not _prepared(item)]
        if local:
            found = [s for s in found if all(s.labels.get(k) == v for k, v in local.items())]
        return SnapshotPage(snapshots=found, next_cursor=page["next_page_token"])

    async def snapshot_delete(self, snapshot_id: str) -> SnapshotDeleteResult:
        # DELETE /images/{id}; a repeat succeeds and an unknown id is not_found there.
        await self._req("DELETE", f"/images/{snapshot_id}")
        return SnapshotDeleteResult(snapshot_id=snapshot_id, state="deleted")

    async def snapshot_cost(self, snapshot_id: str) -> Cost:
        # GET /images/{id}/usage: the image's stored size over time, which outlives the image.
        usage = await self._json("GET", f"/images/{snapshot_id}/usage")
        as_of = _stamp(usage["as_of"])  # Example Cloud's clock, not the adapter's
        lines = []
        for record in usage["records"]:
            start = _stamp(record["from"])
            end = _stamp(record["until"]) if record["until"] else as_of
            seconds = Decimal(str(max((end - start).total_seconds(), 0.0)))
            quantity = (
                Decimal(record["size_bytes"])
                / Decimal(1 << 30)
                * seconds
                / (3600 * HOURS_PER_MONTH)
            )
            lines.append(CostLine("snapshot", None, quantity, "gib_month", start, end))
        return Cost(
            sandbox_id=usage["machine_id"],
            status="final" if all(r["until"] for r in usage["records"]) else "accruing",
            total_usd=None,
            source="usage",
            lines=tuple(lines),
            as_of=as_of,
            snapshot_id=snapshot_id,
        )

    # -- prepared images ---------------------------------------------------------

    @staticmethod
    def _to_prepared(image: Mapping[str, Any]) -> PreparedImage:
        # Example Cloud's build is done when its call returns, so an image it lists is `ready`,
        # and a built image fits a machine of any size (the class states no `image_binds`).
        return PreparedImage(
            id=image["image_id"],
            state="ready",
            error=None,
            resources=None,
            stored_bytes=image["size_bytes"],
            labels=json.loads(image["tags"].get(TAG_LABELS, "{}")),
            created_at=_stamp(image["created"]),
        )

    async def image_prepare(
        self,
        request: ImageRequest,
        *,
        context: AsyncIterable[bytes] | None = None,
        context_size: int | None = None,
        idempotency_key: str,
    ) -> PreparedImage:
        # GET /images?tag=sps.kind:prepared&tag=sps.idem:<key> finds a replay, then POST /images
        # pulls the image at its digest and builds it with the settings the caller resolved:
        # Example Cloud reads none of them from a registry. Its build is done when it returns.
        del context_size
        source = request.source
        if isinstance(source, DockerfileSource):
            raise SpsError("unsupported", "Example Cloud builds no Dockerfile")
        if context is not None:
            raise SpsError("invalid_request", "Only a Dockerfile takes a build context")
        if not isinstance(source, OciSource):
            raise SpsError("unsupported", "Example Cloud pulls only public OCI images")
        tags = {
            TAG_KIND: KIND_PREPARED,
            TAG_IDEM: idempotency_key,
            TAG_BODY: image_fingerprint(request),
            TAG_LABELS: json.dumps(dict(request.labels), sort_keys=True),
            **{f"{TAG_LABEL}{k}": v for k, v in request.labels.items() if "/" not in k},
        }
        found = await self._json(
            "GET",
            "/images",
            params=[
                ("tag", f"{TAG_KIND}:{KIND_PREPARED}"),
                ("tag", f"{TAG_IDEM}:{idempotency_key}"),
            ],
        )
        if found["images"]:
            image = found["images"][0]
            if image["tags"].get(TAG_BODY) != tags[TAG_BODY]:
                raise SpsError("conflict", "Idempotency-Key was used with a different request")
            return self._to_prepared(image)
        config = source.config
        body = {
            "pull": _pull_reference(source),
            "env": dict(config.env),
            "dir": config.workdir,
            "user": config.user,
            "tags": tags,
        }
        image = await self._json(
            "POST", "/images", json=body, timeout=httpx.Timeout(600.0, connect=10.0)
        )
        return self._to_prepared(image)

    async def image_get(self, image_id: str) -> PreparedImage:
        # GET /images/{id}; a deleted image is unknown there, and so is a snapshot here.
        image = await self._json("GET", f"/images/{image_id}")
        if not _prepared(image):
            raise SpsError("not_found", f"No prepared image {image_id}")
        return self._to_prepared(image)

    async def image_list(
        self,
        *,
        labels: Mapping[str, str] | None = None,
        cursor: str | None = None,
        limit: int = 100,
    ) -> ImagePage:
        # GET /images?tag=sps.kind:prepared&tag=l.<k>:<v>&page_token=; "/" keys are checked
        # locally, as for snapshots.
        if not 1 <= limit <= LIST_LIMIT:
            raise SpsError("invalid_request", f"limit must be 1 to {LIST_LIMIT}")
        query: list[tuple[str, str]] = [("tag", f"{TAG_KIND}:{KIND_PREPARED}")]
        local: dict[str, str] = {}
        for key, value in dict(labels or {}).items():
            if "/" in key:
                local[key] = value
            else:
                query.append(("tag", f"{TAG_LABEL}{key}:{value}"))
        query.append(("limit", str(limit)))
        if cursor:
            query.append(("page_token", cursor))
        page = await self._json("GET", "/images", params=query)
        found = [self._to_prepared(item) for item in page["images"]]
        if local:
            found = [i for i in found if all(i.labels.get(k) == v for k, v in local.items())]
        return ImagePage(images=found, next_cursor=page["next_page_token"])

    async def image_delete(self, image_id: str) -> ImageDeleteResult:
        # DELETE /images/{id}; a repeat succeeds and an unknown id is not_found there. A machine
        # started from the image keeps running: Example Cloud removes its files after it ends.
        await self._req("DELETE", f"/images/{image_id}")
        return ImageDeleteResult(id=image_id, state="deleted")

    async def terminal_open(self, sandbox_id: str, request: TerminalRequest) -> Terminal:
        # POST /machines/{id}/tty starts the program on a pseudo-terminal and returns the path
        # of its WebSocket; the WebSocket is then the terminal. A missing working directory is
        # a generic failure there, so a cwd is probed first, as `run` does.
        if request.cwd is not None:
            probe = [
                "python3",
                "-c",
                "import os,sys;sys.exit(not os.path.isdir(sys.argv[1]))",
                request.cwd,
            ]
            check = {"cmd": probe, "timeout_s": 30}
            if (await self._json("POST", f"/machines/{sandbox_id}/exec", json=check))["code"]:
                raise SpsError("not_found", f"No such directory: {request.cwd}")
        body: dict[str, Any] = {
            "cmd": None if request.argv is None else list(request.argv),
            "env": dict(request.env),
            "cols": request.columns,
            "rows": request.rows,
            "term": request.term,
        }
        if request.cwd is not None:
            body["dir"] = request.cwd
        tty = await self._json("POST", f"/machines/{sandbox_id}/tty", json=body)
        url = str(self._http.base_url).rstrip("/").replace("http", "ws", 1) + tty["ws"]
        socket = await self._connect(url, {"X-Api-Key": self.credentials["api_key"]})

        async def resize(columns: int, rows: int) -> None:
            await self._req("POST", f"{tty['ws']}/resize", json={"cols": columns, "rows": rows})

        return ExampleTerminal(socket, resize)

    async def aclose(self) -> None:
        await self._http.aclose()
