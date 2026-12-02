# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""Offline API replays using response shapes from BoxCompute's public OpenAPI document."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterable
from decimal import Decimal
from typing import Any

import httpx
import pytest
from sandbox_provider_spec.v1 import CreateRequest, RunRequest, SpsError

from sps_provider_boxcompute import BoxComputeProvider


class FakeBoxCompute:
    def __init__(self) -> None:
        self.requests: list[tuple[str, str, dict[str, str]]] = []
        self.create_body: dict[str, Any] | None = None
        self.file_bytes = b"hello BoxCompute"
        self.written_file: bytes | None = None

    async def handle(self, request: httpx.Request) -> httpx.Response:
        body = await request.aread()
        path = request.url.path.removeprefix("/api/v2")
        self.requests.append((request.method, path, dict(request.headers)))
        if request.headers.get("authorization") != "Bearer test-key":
            return self._json(request, 401, {"code": "INVALID_API_KEY", "error": "invalid key"})

        if request.method == "POST" and path == "/sandboxes":
            self.create_body = json.loads(body)
            return self._json(request, 201, {"sandbox": self._sandbox(**self.create_body)})
        if request.method == "GET" and path == "/sandboxes":
            metadata = dict(
                item.split("=", 1) for item in request.url.params.get_list("metadata")
            )
            return self._json(request, 200, {"sandboxes": [self._sandbox(metadata=metadata)]})
        if path == "/sandboxes/sbx_test" and request.method == "GET":
            return self._json(request, 200, {"sandbox": self._sandbox()})
        if path == "/sandboxes/sbx_test" and request.method == "DELETE":
            return httpx.Response(204, request=request)
        if path in {"/sandboxes/sbx_test/stop", "/sandboxes/sbx_test/start"}:
            state = "cold" if path.endswith("/stop") else "running"
            return self._json(request, 200, {"sandbox": self._sandbox(state=state)})
        if path == "/sandboxes/sbx_test/execute" and request.method == "POST":
            return self._json(
                request,
                200,
                {
                    "result": {
                        "exitCode": 0,
                        "stdout": "ok\n",
                        "stderr": "",
                        "stdoutTruncated": False,
                        "stderrTruncated": False,
                        "timedOut": False,
                    }
                },
            )
        if path == "/sandboxes/sbx_test/files/content" and request.method == "GET":
            return httpx.Response(
                200,
                headers={
                    "Accept-Ranges": "bytes",
                    "X-BoxCompute-Offset": "0",
                    "X-BoxCompute-Next-Offset": str(len(self.file_bytes)),
                    "X-BoxCompute-File-Size": str(len(self.file_bytes)),
                    "X-BoxCompute-EOF": "true",
                },
                content=self.file_bytes,
                request=request,
            )
        if path == "/sandboxes/sbx_test/files/content" and request.method == "PUT":
            self.written_file = body
            return httpx.Response(204, request=request)
        if path == "/sandboxes/sbx_test/files/list":
            return self._json(
                request,
                200,
                {
                    "entries": [
                        {
                            "name": "item.txt",
                            "path": "/workspace/item.txt",
                            "kind": "file",
                            "size": len(self.file_bytes),
                            "mtimeMs": 1_800_000_000_000,
                        }
                    ],
                    "nextCursor": None,
                },
            )
        if path == "/sandboxes/sbx_test/files/stat":
            if request.url.params.get("path") == "/workspace/missing":
                return self._json(
                    request, 404, {"code": "FILE_NOT_FOUND", "error": "file not found"}
                )
            return self._json(
                request,
                200,
                {
                    "file": {
                        "path": "/workspace/item.txt",
                        "kind": "file",
                        "isSymbolicLink": False,
                        "size": len(self.file_bytes),
                        "mtimeMs": 1_800_000_000_000,
                    }
                },
            )
        if path in {
            "/sandboxes/sbx_test/costs",
            "/deleted-sandboxes/sbx_test/costs",
        }:
            return httpx.Response(
                200,
                headers={"Date": "Tue, 02 Dec 2026 18:00:00 GMT"},
                json={"costs": self._costs()},
                request=request,
            )
        return self._json(request, 404, {"code": "NOT_FOUND", "error": "route not found"})

    @staticmethod
    def _sandbox(
        *,
        workspaceId: str = "ws_test",
        vmSandbox: bool = True,
        size: str = "small",
        diskGiB: int = 30,
        metadata: dict[str, str] | None = None,
        blockNetwork: bool = False,
        autoResume: bool = True,
        state: str = "running",
        **_: Any,
    ) -> dict[str, Any]:
        return {
            "id": "sbx_test",
            "workspaceId": workspaceId,
            "name": "test",
            "state": state,
            "vmSandbox": vmSandbox,
            "blockNetwork": blockNetwork,
            "size": size,
            "diskGiB": diskGiB,
            "metadata": metadata or {},
            "autoResume": autoResume,
            "organization": None,
            "createdAt": 1_800_000_000_000,
            "lastUsedAt": None,
        }

    @staticmethod
    def _costs() -> dict[str, Any]:
        return {
            "sandbox": {
                "runs": 1,
                "billableSeconds": 60,
                "settledMicros": 50000,
                "estimatedMicros": 50000,
                "id": "sbx_test",
                "sandboxId": "sbx_test",
                "name": "test",
                "deleted": False,
                "vmSandbox": True,
                "size": "small",
                "createdByApiKeyId": None,
                "createdAt": 1_800_000_000_000,
                "deletedAt": None,
                "firstStartedAt": 1_800_000_000_000,
                "lastEndedAt": 1_800_000_060_000,
            },
            "createdByApiKey": None,
            "currency": "usd",
            "estimates": "available",
            "runs": [
                {
                    "startedAt": 1_800_000_000_000,
                    "endedAt": 1_800_000_060_000,
                    "runtimeSeconds": 60,
                    "billableSeconds": 60,
                    "rateMicrosPerMinute": 50000,
                    "amountMicros": 50000,
                }
            ],
            "running": [],
            "truncated": False,
        }

    @staticmethod
    def _json(request: httpx.Request, status: int, data: dict[str, Any]) -> httpx.Response:
        return httpx.Response(status, json=data, request=request)


class FakeTransport(httpx.AsyncBaseTransport):
    def __init__(self, api: FakeBoxCompute) -> None:
        self.api = api

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return await self.api.handle(request)


def _provider(api: FakeBoxCompute) -> BoxComputeProvider:
    return BoxComputeProvider(
        {"api_key": "test-key", "workspace_id": "ws_test"}, transport=FakeTransport(api)
    )


async def _bytes(chunks: AsyncIterable[bytes]) -> bytes:
    return b"".join([part async for part in chunks])


def test_discovery_refuses_false_sps_11_claims() -> None:
    async def scenario() -> None:
        provider = _provider(FakeBoxCompute())
        try:
            with pytest.raises(SpsError, match="1 MiB"):
                await provider.discovery()
        finally:
            await provider.aclose()

    asyncio.run(scenario())


def test_offline_api_mapping() -> None:
    async def scenario() -> None:
        api = FakeBoxCompute()
        provider = _provider(api)
        try:
            created = await provider.create(
                CreateRequest(
                    resources={"cpu_min": 1.5, "memory_min_mib": 3072},
                    labels={"owner": "test"},
                ),
                idempotency_key="test-create",
            )
            assert created.id == "sbx_test"
            assert created.state == "running"
            assert api.create_body == {
                "workspaceId": "ws_test",
                "vmSandbox": True,
                "size": "large",
                "diskGiB": 30,
                "blockNetwork": False,
                "autoResume": True,
                "metadata": {"owner": "test"},
            }
            assert any(
                method == "POST"
                and path == "/sandboxes"
                and headers.get("idempotency-key") == "test-create"
                for method, path, headers in api.requests
            )

            assert (await provider.get("sbx_test")).state == "running"
            assert (await provider.pause("sbx_test")).state == "paused"
            assert (await provider.resume("sbx_test")).state == "running"

            run = await provider.run(
                "sbx_test", RunRequest(argv=("echo", "ok"), timeout_ms=1000, output_limit_bytes=32)
            )
            assert run.stdout == "ok\n"
            assert run.exit_code == 0

            listed = await provider.list(labels={"owner": "test"})
            assert [sandbox.id for sandbox in listed.sandboxes] == ["sbx_test"]
            assert listed.sandboxes[0].labels == {"owner": "test"}

            file_stream = await provider.files_read("sbx_test", "/workspace/item.txt")
            assert await _bytes(file_stream.chunks) == api.file_bytes

            async def source() -> AsyncIterable[bytes]:
                yield b"written"

            await provider.files_write(
                "sbx_test", "/workspace/output.txt", source(), size=len(b"written")
            )
            assert api.written_file == b"written"
            directory = await provider.files_list("sbx_test", "/workspace")
            assert directory.entries[0].name == "item.txt"
            assert (await provider.files_exists("sbx_test", "/workspace/item.txt")).exists
            assert not (await provider.files_exists("sbx_test", "/workspace/missing")).exists

            cost = await provider.cost("sbx_test")
            assert cost.total_usd == Decimal("0.05")
            assert cost.source == "reported"
            assert cost.status == "accruing"

            await provider.destroy("sbx_test")
            await provider.cost("sbx_test")
            assert any(path == "/deleted-sandboxes/sbx_test/costs" for _, path, _ in api.requests)
        finally:
            await provider.aclose()

    asyncio.run(scenario())


def test_requests_outside_documented_limits_are_rejected() -> None:
    async def scenario() -> None:
        provider = _provider(FakeBoxCompute())
        try:
            with pytest.raises(SpsError, match="one-second resolution"):
                await provider.run("sbx_test", RunRequest(argv=("true",), timeout_ms=1500))
            with pytest.raises(SpsError, match="1 MiB"):
                await provider.run("sbx_test", RunRequest(argv=("true",), output_limit_bytes=16 << 20))
            with pytest.raises(SpsError, match="/workspace"):
                await provider.files_read("sbx_test", "/workspace/../etc/passwd")
        finally:
            await provider.aclose()

    asyncio.run(scenario())
