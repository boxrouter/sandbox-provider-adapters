# SPDX-FileCopyrightText: Kubi
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""Offline tests: Kubi's API answered by httpx.MockTransport."""

from __future__ import annotations

import asyncio
import hashlib
import json
import subprocess
from datetime import UTC, datetime

import httpx
import pytest
from sandbox_provider_spec.v1 import CreateRequest, RunRequest, SpsError

import sps_provider_kubi
from sps_provider_kubi import KubiProvider
from sps_provider_kubi.facts import ENV_PATH, ENV_SUFFIX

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


def _exec_reply(
    argv_seen: list[list[str]], files: dict[str, bytes] | None = None, env: bool = True
):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/files") and request.method == "PUT":
            (files if files is not None else {})[request.url.params["path"]] = request.content
            return httpx.Response(200, json={"path": request.url.params["path"], "size_bytes": 1})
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
        name = "sps-x" + (ENV_SUFFIX if env else "")
        return httpx.Response(200, json={**SCREEN, "name": name})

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
    for env in ({"A-B": "1"}, {"1A": "1"}, {"A": "nul\0byte"}):
        with pytest.raises(SpsError) as err:
            asyncio.run(p.run(SCREEN["id"], RunRequest(argv=["true"], env=env)))
        assert err.value.code == "invalid_request"
    with pytest.raises(SpsError) as err:
        asyncio.run(p.run(SCREEN["id"], RunRequest(argv=["true"], env={"A": "x" * 65536})))
    assert err.value.code == "too_large"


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
    assert (err.value.code, err.value.outcome) == ("unavailable", "unknown")  # the screen stays


def test_a_create_whose_screen_cannot_be_read_is_unknown(monkeypatch) -> None:
    monkeypatch.setattr(sps_provider_kubi, "READ_WAIT_S", 0)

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


# -- the review of 2026-11-29 ---------------------------------------------------------


def _no_sleep(monkeypatch) -> None:
    async def no_sleep(_s: float) -> None:
        return None

    monkeypatch.setattr(sps_provider_kubi.asyncio, "sleep", no_sleep)


def _destroy(state_after_409: str | None, state: str = "running"):
    calls: list[str] = []
    reads = iter([state, state_after_409])

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.method)
        if request.method == "DELETE":
            body = {
                "error": {
                    "code": "OPERATION_IN_PROGRESS",
                    "message": "stopping",
                    "outcome": "not_applied",
                }
            }
            return httpx.Response(409, json=body)
        return httpx.Response(200, json={**SCREEN, "name": "sps-x", "state": next(reads)})

    return handler, calls


def test_destroy_reports_destroyed_only_when_kubi_accepted_the_end() -> None:
    handler, calls = _destroy("stopping")
    with pytest.raises(SpsError) as err:
        asyncio.run(provider(handler).destroy(SCREEN["id"]))
    assert err.value.code == "conflict" and err.value.retry_after_seconds
    handler, calls = _destroy("deleting")
    assert asyncio.run(provider(handler).destroy(SCREEN["id"])).state == "destroyed"
    handler, calls = _destroy(None, state="deleting")
    assert asyncio.run(provider(handler).destroy(SCREEN["id"])).state == "destroyed"
    assert "DELETE" not in calls


def _create_flow(screen_state: str, replayed: bool, env_put: int = 200):
    seen: list[tuple[str, str]] = []
    name: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path))
        if request.method == "POST":
            name["n"] = json.loads(request.content)["name"]
            headers = {"Idempotent-Replayed": "true"} if replayed else {}
            return httpx.Response(
                202, json={"id": "op_1", "screen_id": SCREEN["id"]}, headers=headers
            )
        if request.method == "DELETE":
            return httpx.Response(202, json={"id": "op_2"})
        if request.method == "PUT":
            if env_put == 200:
                return httpx.Response(200, json={"path": ENV_PATH, "size_bytes": 1})
            code = "SCREEN_NOT_RUNNING" if env_put == 409 else "RATE_LIMITED"
            return httpx.Response(
                env_put, json={"error": {"code": code, "message": "no", "retry_after": 2}}
            )
        if "/operations/" in request.url.path:
            return httpx.Response(200, json={"id": "op_1", "status": "succeeded"})
        return httpx.Response(200, json={**SCREEN, "name": name["n"], "state": screen_state})

    return handler, seen


def test_a_replayed_create_returns_its_sandbox_and_never_deletes_it() -> None:
    handler, seen = _create_flow("stopped", replayed=True)
    box = asyncio.run(provider(handler).create(CreateRequest(env={"A": "1"}), idempotency_key="k"))
    assert box.state == "paused" and not [m for m, _ in seen if m in ("DELETE", "PUT")]
    handler, seen = _create_flow("running", replayed=True, env_put=409)
    with pytest.raises(SpsError):
        asyncio.run(provider(handler).create(CreateRequest(env={"A": "1"}), idempotency_key="k"))
    assert "DELETE" not in [m for m, _ in seen]


def test_a_rate_limit_during_create_keeps_the_screen() -> None:
    handler, seen = _create_flow("running", replayed=False, env_put=429)
    with pytest.raises(SpsError) as err:
        asyncio.run(provider(handler).create(CreateRequest(env={"A": "1"}), idempotency_key="k"))
    assert (err.value.code, err.value.outcome, err.value.retry_after_seconds) == (
        "unavailable",
        "unknown",
        2,
    )
    assert "DELETE" not in [m for m, _ in seen]
    handler, seen = _create_flow("running", replayed=False, env_put=409)
    with pytest.raises(SpsError):
        asyncio.run(provider(handler).create(CreateRequest(env={"A": "1"}), idempotency_key="k"))
    assert "DELETE" in [m for m, _ in seen]  # a fresh create that was refused is cleaned up


def test_only_ended_screens_are_destroyed() -> None:
    states = {
        "waiting": "running",
        "migrating": "running",
        "provisioning": "running",
        "stopped": "paused",
        "failed": "stopped",
        "deleting": "destroyed",
        "deleted": "destroyed",
    }
    for kubi, sps in states.items():
        screen = {**SCREEN, "name": "sps-x", "state": kubi}
        assert KubiProvider._to_sandbox(screen).state == sps, kubi
    page = {"data": [{**SCREEN, "name": "sps-x", "state": "waiting"}], "next": None}
    listed = asyncio.run(provider(lambda r: httpx.Response(200, json=page)).list())
    assert len(listed.sandboxes) == 1


def test_dropped_output_is_a_provider_error_of_unknown_outcome() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if "/exec" in request.url.path:
            reply = {
                "id": "ex_1",
                "status": "exited",
                "exit_code": 0,
                "stdout": "tail",
                "stderr": "",
                "stdout_bytes": 40 << 20,
                "stdout_next": 40 << 20,
                "stderr_bytes": 0,
                "output_dropped": True,
            }
            return httpx.Response(200, json=reply)
        return httpx.Response(200, json={**SCREEN, "name": "sps-x"})

    with pytest.raises(SpsError) as err:
        asyncio.run(provider(handler).run(SCREEN["id"], RunRequest(argv=["yes"])))
    assert (err.value.code, err.value.outcome) == ("provider_error", "unknown")


def _refused(request: CreateRequest) -> str:
    with pytest.raises(SpsError) as err:
        asyncio.run(provider(lambda r: httpx.Response(500)).create(request, idempotency_key="k"))
    return err.value.code


def test_create_meets_only_the_claimed_knobs_and_every_stated_fact(monkeypatch) -> None:
    handler, _ = _create_flow("running", replayed=False)
    meets = [
        CreateRequest(requirements={"pause_resume": {"keeps": "files_only"}}),
        CreateRequest(requirements={"pause_resume": {"keeps": ["files_only", "files_and_memory"]}}),
        CreateRequest(requirements={"pause_resume": {"keeps": "any"}, "processes": {}}),
        CreateRequest(requirements={"processes": {"cancel": True, "input": False}}),
        CreateRequest(resources={"outbound_traffic": ["udp", "any_tcp"], "region": "EEA"}),
        CreateRequest(resources={"disk_min_mib": 40000, "kernel": ["dedicated"]}),
    ]
    for request in meets:
        assert (
            asyncio.run(provider(handler).create(request, idempotency_key="k")).state == "running"
        )
    refused = [
        CreateRequest(requirements={"pause_resume": {"keeps": "files_and_memory"}}),
        CreateRequest(requirements={"processes": {"input": True}}),
        CreateRequest(requirements={"processes": {"cancel": "yes"}}),
        CreateRequest(requirements={"processes": {"timeout": 5}}),
        CreateRequest(requirements={"previews": {}}),
        CreateRequest(resources={"outbound_traffic": ["smtp"]}),
        CreateRequest(resources={"region": "US"}),
    ]
    for request in refused:
        assert _refused(request) == "unsupported", request


def test_a_request_that_names_a_user_is_unsupported() -> None:
    p = provider(_exec_reply([]))
    calls = [
        p.run(SCREEN["id"], RunRequest(argv=["id"], user="user")),
        p.process_start(
            SCREEN["id"], sps_provider_kubi.ProcessStartRequest(argv=["id"], user="user")
        ),
        p.files_write(SCREEN["id"], "/tmp/f", _bytes(b"x"), size=1, user="user"),
    ]
    for call in calls:
        with pytest.raises(SpsError) as err:
            asyncio.run(call)
        assert err.value.code == "unsupported"


async def _bytes(data: bytes):
    yield data


def test_all_32_labels_are_the_caller_s_and_the_env_mark_is_the_name() -> None:
    handler, seen = _create_flow("running", replayed=False)
    posted: list[dict] = []

    def h(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            posted.append(json.loads(request.content))
        return handler(request)

    labels = {f"l{i}": "v" for i in range(31)} | {"kubi.sps-adapter/env": "mine"}
    asyncio.run(
        provider(h).create(CreateRequest(labels=labels, env={"A": "1"}), idempotency_key="k")
    )
    assert posted[0]["labels"] == labels and posted[0]["name"].endswith(ENV_SUFFIX)


def test_a_32_kib_argument_and_64_kib_of_env_reach_the_program(tmp_path) -> None:
    for has_env in (False, True):
        argv_seen: list[list[str]] = []
        files: dict[str, bytes] = {}
        p = provider(_exec_reply(argv_seen, files, env=has_env))
        big = "x" * 32000 + "'\"$HOME\n--"
        env = {f"V{i}": "y" * 1000 for i in range(60)}
        script = (
            "import hashlib, os, sys; "
            "print(hashlib.sha256(sys.argv[1].encode()).hexdigest(), len(os.environ['V59']), os.environ.get('A'))"
        )
        asyncio.run(p.run(SCREEN["id"], RunRequest(argv=["python3", "-c", script, big], env=env)))
        ((path, launcher),) = files.items()
        assert argv_seen[0][:2] == ["/bin/bash", "-c"] and argv_seen[0][-1] == path
        local = tmp_path / f"launch-{has_env}"
        local.write_bytes(launcher)
        env_file = tmp_path / "env.sh"
        env_file.write_text("export A=from-create\n")
        argv = [a.replace(ENV_PATH, str(env_file)) for a in argv_seen[0][:-1]] + [str(local)]
        out = subprocess.run(argv, capture_output=True, text=True, check=True).stdout.split()
        want = hashlib.sha256(big.encode()).hexdigest()
        assert out == [want, "1000", "from-create" if has_env else "None"]
        assert not local.exists()  # the launcher deletes its file


def test_previews_are_not_offered() -> None:
    with pytest.raises(SpsError) as err:
        asyncio.run(provider(lambda r: httpx.Response(500)).preview_link(SCREEN["id"], 8080))
    assert err.value.code == "unsupported"


def test_a_write_onto_a_directory_is_invalid_request() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "PUT":
            return httpx.Response(500, json={"error": {"code": "INTERNAL", "message": "is a dir"}})
        if request.url.path.endswith("/exec"):
            reply = {"id": "ex_1", "status": "exited", "exit_code": 0, "stdout": "", "stderr": ""}
            return httpx.Response(200, json={**reply, "stdout_bytes": 0, "stderr_bytes": 0})
        return httpx.Response(200, json={**SCREEN, "name": "sps-x"})

    with pytest.raises(SpsError) as err:
        asyncio.run(provider(handler).files_write(SCREEN["id"], "/tmp", _bytes(b"x"), size=1))
    assert err.value.code == "invalid_request"


def test_output_dropped_on_a_later_page_is_lost() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(200, json={"id": "ex_1", "status": "running"})
        if "/exec/" in request.url.path:
            q = request.url.params
            reply = {
                "id": "ex_1",
                "status": "exited",
                "exit_code": 0,
                "stderr": "",
                "stdout_bytes": 20 << 20,
                "stderr_bytes": 0,
            }
            if q.get("until") == "exit":
                return httpx.Response(200, json={**reply, "stdout": "", "stdout_next": 20 << 20})
            return httpx.Response(
                200,
                json={**reply, "stdout": "late", "stdout_next": 20 << 20, "output_dropped": True},
            )
        return httpx.Response(200, json={**SCREEN, "name": "sps-x"})

    with pytest.raises(SpsError) as err:
        asyncio.run(provider(handler).run(SCREEN["id"], RunRequest(argv=["yes"])))
    assert (err.value.code, err.value.outcome) == ("provider_error", "unknown")


def _gone_replay(replayed: bool, spend_name: str | None = None):
    sent: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            sent["name"] = json.loads(request.content)["name"]
            body = {"id": "op_1", "screen_id": SCREEN["id"], "created_at": "2026-11-29T10:00:00Z"}
            headers = {"Idempotent-Replayed": "true"} if replayed else {}
            return httpx.Response(202, json=body, headers=headers)
        if request.url.path.endswith("/spend"):
            return httpx.Response(
                200, json={"screen_id": SCREEN["id"], "name": spend_name or sent["name"]}
            )
        return httpx.Response(404, json={"error": {"code": "SCREEN_NOT_FOUND", "message": "gone"}})

    return handler


def test_a_replay_after_destroy_returns_the_ended_sandbox() -> None:
    box = asyncio.run(
        provider(_gone_replay(True)).create(CreateRequest(labels={"a": "b"}), idempotency_key="k")
    )
    assert (box.id, box.state, dict(box.labels)) == (SCREEN["id"], "destroyed", {"a": "b"})
    assert box.created_at == datetime(2026, 11, 29, 10, tzinfo=UTC)


def test_a_replay_after_destroy_with_another_body_is_a_conflict() -> None:
    with pytest.raises(SpsError) as err:
        asyncio.run(
            provider(_gone_replay(True, spend_name="sps-other")).create(
                CreateRequest(), idempotency_key="k"
            )
        )
    assert err.value.code == "conflict"


def test_a_first_create_that_reads_404_is_unknown() -> None:
    with pytest.raises(SpsError) as err:
        asyncio.run(provider(_gone_replay(False)).create(CreateRequest(), idempotency_key="k"))
    assert (err.value.code, err.value.outcome) == ("unavailable", "unknown")


def test_a_failed_directory_probe_keeps_the_writes_own_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "PUT":
            return httpx.Response(
                503, json={"error": {"code": "SCREEN_UNAVAILABLE", "outcome": "unknown"}}
            )
        if request.url.path.endswith("/exec"):
            return httpx.Response(429, json={"error": {"code": "RATE_LIMITED", "retry_after": 5}})
        return httpx.Response(200, json={**SCREEN, "name": "sps-x"})

    with pytest.raises(SpsError) as err:
        asyncio.run(provider(handler).files_write(SCREEN["id"], "/tmp/f", _bytes(b"x"), size=1))
    assert (err.value.code, err.value.outcome) == ("unavailable", "unknown")
