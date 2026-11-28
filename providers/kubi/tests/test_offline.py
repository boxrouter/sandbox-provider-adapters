# SPDX-FileCopyrightText: Kubi
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""Offline tests: Kubi's API answered by httpx.MockTransport."""

from __future__ import annotations

import asyncio
import json
import subprocess

import httpx
import pytest
from sandbox_provider_spec.v1 import CreateRequest, RunRequest, SpsError

import sps_provider_kubi
from sps_provider_kubi import KubiProvider
from sps_provider_kubi.facts import ENV_LABEL, ENV_PATH

SCREEN = {
    "id": "scr_aaaaaaaaaaaaaaaaaaaa",
    "kind": "disposable",
    "state": "running",
    "labels": {"team": "a"},
    "ends_at": "2026-11-28T01:00:00Z",
    "created_at": "2026-11-28T00:00:00Z",
}


def provider(handler) -> KubiProvider:
    return KubiProvider({"api_key": "k"}, transport=httpx.MockTransport(handler))


def test_create_sends_the_key_lifetime_and_labels_and_refuses_another_body() -> None:
    seen: list[httpx.Request] = []
    name: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.method == "POST":
            body = json.loads(request.content)
            name.setdefault("first", body["name"])
            return httpx.Response(202, json={"id": "op_1", "screen_id": SCREEN["id"]})
        return httpx.Response(200, json={**SCREEN, "name": name["first"]})

    p = provider(handler)
    box = asyncio.run(
        p.create(CreateRequest(lifetime_seconds=90, labels={"team": "a"}), idempotency_key="k1")
    )
    post = json.loads(seen[0].content)
    assert seen[0].headers["idempotency-key"] == "k1"
    assert (
        post["kind"] == "disposable" and post["ends_in_s"] == 90 and post["labels"] == {"team": "a"}
    )
    assert box.state == "running" and box.labels == {"team": "a"}
    with pytest.raises(SpsError) as err:
        asyncio.run(p.create(CreateRequest(lifetime_seconds=91), idempotency_key="k1"))
    assert err.value.code == "conflict"


def test_other_screens_of_the_account_are_unknown() -> None:
    p = provider(lambda r: httpx.Response(200, json={**SCREEN, "name": "my-own-screen"}))
    with pytest.raises(SpsError) as err:
        asyncio.run(p.get(SCREEN["id"]))
    assert err.value.code == "not_found"


def test_kubi_errors_map_to_sps_codes() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        body = {
            "error": {
                "code": "NO_CAPACITY",
                "message": "no room",
                "retry_after": 30,
                "outcome": "not_applied",
            }
        }
        return httpx.Response(409, json=body)

    with pytest.raises(SpsError) as err:
        asyncio.run(provider(handler).create(CreateRequest(), idempotency_key="k"))
    assert err.value.code == "unavailable" and err.value.retry_after_seconds == 30


def test_lifetime_under_a_minute_is_unsupported() -> None:
    with pytest.raises(SpsError) as err:
        asyncio.run(
            provider(lambda r: httpx.Response(500)).create(
                CreateRequest(lifetime_seconds=30), idempotency_key="k"
            )
        )
    assert err.value.code == "unsupported"


def test_run_returns_exit_code_and_output() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/exec"):
            return httpx.Response(
                200,
                json={
                    "id": "ex_1",
                    "status": "exited",
                    "exit_code": 3,
                    "stdout": "hi\n",
                    "stderr": "",
                    "stdout_bytes": 3,
                    "stderr_bytes": 0,
                    "stdout_next": 3,
                    "stderr_next": 0,
                },
            )
        return httpx.Response(200, json={**SCREEN, "name": "sps-x"})

    res = asyncio.run(
        provider(handler).run(SCREEN["id"], RunRequest(argv=["sh", "-c", "echo hi; exit 3"]))
    )
    assert res.exit_code == 3 and res.stdout == "hi\n" and not res.timed_out


def test_run_keeps_stderr_when_stdout_is_empty() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/exec"):
            err = "mkdir: cannot create directory: No such file or directory\n"
            return httpx.Response(
                200,
                json={
                    "id": "ex_1",
                    "status": "exited",
                    "exit_code": 1,
                    "stdout": "",
                    "stderr": err,
                    "stdout_bytes": 0,
                    "stderr_bytes": len(err),
                    "stdout_next": 0,
                    "stderr_next": len(err),
                },
            )
        return httpx.Response(200, json={**SCREEN, "name": "sps-x"})

    res = asyncio.run(provider(handler).run(SCREEN["id"], RunRequest(argv=["mkdir", "/tmp/q/w"])))
    assert res.exit_code == 1 and res.stdout == "" and "No such file" in res.stderr


def test_destroy_never_claims_a_screen_that_is_not_ours() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/spend"):
            return httpx.Response(
                200, json={"name": "customer-screen", "final": False, "hours": []}
            )
        return httpx.Response(200, json={**SCREEN, "name": "customer-screen"})

    with pytest.raises(SpsError) as err:
        asyncio.run(provider(handler).destroy(SCREEN["id"]))
    assert err.value.code == "not_found"


def test_env_names_must_be_shell_names() -> None:
    with pytest.raises(SpsError) as err:
        asyncio.run(
            provider(lambda r: httpx.Response(500)).create(
                CreateRequest(env={"A.B": "1"}), idempotency_key="k"
            )
        )
    assert err.value.code == "invalid_request"


def test_static_discovery_needs_no_credentials() -> None:
    d = KubiProvider.static_discovery()
    assert d.spec_version == "1.1" and d.limits.file_bytes == 1 << 30


def _exec_reply(argv_seen: list[list[str]]):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/exec"):
            argv_seen.append(json.loads(request.content)["argv"])
            return httpx.Response(
                200,
                json={
                    "id": "ex_1",
                    "status": "exited",
                    "exit_code": 0,
                    "stdout": "",
                    "stderr": "",
                    "stdout_bytes": 0,
                    "stderr_bytes": 0,
                },
            )
        labels = {**SCREEN["labels"], ENV_LABEL: "1"}
        return httpx.Response(200, json={**SCREEN, "name": "sps-x", "labels": labels})

    return handler


def test_create_env_and_call_env_both_reach_the_command(tmp_path) -> None:
    seen: list[list[str]] = []
    p = provider(_exec_reply(seen))
    cmd = ["sh", "-c", 'printf "%s|%s|%s" "$A" "$B" "$1"', "x", "-- arg"]
    asyncio.run(p.run(SCREEN["id"], RunRequest(argv=cmd, env={"B": "call b", "C": ""})))
    asyncio.run(p.run(SCREEN["id"], RunRequest(argv=cmd)))
    env_file = tmp_path / "env.sh"
    env_file.write_text("export A='create a'\nexport B='create b'\n")
    outputs = []
    for argv in seen:
        argv = [a.replace(ENV_PATH, str(env_file)) for a in argv]
        outputs.append(subprocess.run(argv, capture_output=True, text=True, check=True).stdout)
    assert outputs == ["create a|call b|-- arg", "create a|create b|-- arg"]


def test_a_command_reads_the_screen_once() -> None:
    seen: list[httpx.Request] = []
    inner = _exec_reply([])

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return inner(request)

    p = provider(handler)
    for _ in range(3):
        asyncio.run(p.run(SCREEN["id"], RunRequest(argv=["true"])))
    assert [r.method for r in seen].count("GET") == 1


def test_call_env_names_are_checked_too() -> None:
    p = provider(_exec_reply([]))
    for env in ({"A-B": "1"}, {"A" * 65: "1"}, {f"V{i}": "1" for i in range(51)}):
        with pytest.raises(SpsError) as err:
            asyncio.run(p.run(SCREEN["id"], RunRequest(argv=["true"], env=env)))
        assert err.value.code == "invalid_request"


def _me(credit: str, state: str) -> dict:
    return {
        "screens": {"count": 1, "cap": 6},
        "templates": {"count": 2, "cap": 5},
        "billing": {"state": state, "credit_state": credit},
    }


def test_capacity_follows_kubi_s_refusals_and_reports_templates() -> None:
    def cap(credit: str, state: str):
        me = _me(credit, state)
        return asyncio.run(provider(lambda r: httpx.Response(200, json=me)).account_capacity())

    assert cap("low", "none").can_start is True
    assert cap("empty", "ok").can_start is False
    assert cap("ok", "hold").can_start is False
    stored = cap("ok", "ok").stored_artifacts
    assert stored is not None and (stored.used, stored.limit) == (2, 5)


def test_create_waits_out_a_busy_api(monkeypatch) -> None:
    async def no_sleep(_s: float) -> None:
        return None

    monkeypatch.setattr(sps_provider_kubi.asyncio, "sleep", no_sleep)
    name: dict[str, str] = {}
    polls = iter(
        [
            httpx.Response(
                429, json={"error": {"code": "RATE_LIMITED", "message": "slow", "retry_after": 1}}
            ),
            httpx.Response(200, json={"id": "op_1", "status": "running"}),
            httpx.Response(200, json={"id": "op_1", "status": "succeeded"}),
        ]
    )
    deleted: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            name["n"] = json.loads(request.content)["name"]
            return httpx.Response(202, json={"id": "op_1", "screen_id": SCREEN["id"]})
        if request.method == "DELETE":
            deleted.append(request.url.path)
            return httpx.Response(202, json={"id": "op_2"})
        if "/operations/" in request.url.path:
            return next(polls)
        state = "running" if name.get("done") else "provisioning"
        name["done"] = "1"
        return httpx.Response(200, json={**SCREEN, "name": name["n"], "state": state})

    box = asyncio.run(provider(handler).create(CreateRequest(), idempotency_key="k"))
    assert box.state == "running" and not deleted


def test_a_refused_create_is_deleted_and_says_so() -> None:
    name: dict[str, str] = {}

    def handler(delete_status: int):
        def h(request: httpx.Request) -> httpx.Response:
            if request.method == "POST":
                name["n"] = json.loads(request.content)["name"]
                return httpx.Response(202, json={"id": "op_1", "screen_id": SCREEN["id"]})
            if request.method == "DELETE":
                return httpx.Response(delete_status, json={"id": "op_2"})
            if "/operations/" in request.url.path:
                err = {"code": "CREDIT_EXHAUSTED", "message": "no credit"}
                return httpx.Response(200, json={"id": "op_1", "status": "failed", "error": err})
            return httpx.Response(200, json={**SCREEN, "name": name["n"], "state": "provisioning"})

        return h

    with pytest.raises(SpsError) as err:
        asyncio.run(provider(handler(202)).create(CreateRequest(), idempotency_key="k"))
    assert (err.value.code, err.value.outcome) == ("quota_exceeded", "failed")
    with pytest.raises(SpsError) as err:
        asyncio.run(provider(handler(503)).create(CreateRequest(), idempotency_key="k"))
    assert (err.value.code, err.value.outcome) == ("quota_exceeded", "failed")


def test_a_create_whose_screen_cannot_be_read_is_unknown() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(202, json={"id": "op_1", "screen_id": SCREEN["id"]})
        body = {"error": {"code": "RATE_LIMITED", "message": "slow", "retry_after": 3}}
        return httpx.Response(429, json=body)

    with pytest.raises(SpsError) as err:
        asyncio.run(provider(handler).create(CreateRequest(), idempotency_key="k"))
    assert (err.value.code, err.value.outcome, err.value.retry_after_seconds) == (
        "unavailable",
        "unknown",
        3,
    )


def test_a_key_still_in_use_is_a_conflict_to_retry() -> None:
    body = {"error": {"code": "IDEMPOTENCY_KEY_IN_USE", "message": "running", "retry_after": 2}}
    with pytest.raises(SpsError) as err:
        asyncio.run(
            provider(lambda r: httpx.Response(409, json=body)).create(
                CreateRequest(), idempotency_key="k"
            )
        )
    assert err.value.code == "conflict" and err.value.retry_after_seconds == 2
