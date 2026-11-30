# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""The account's `discovery()` reads the subscription tier, and `confirmed_conditions` answers
`tier_2_or_higher` from it (`discovery_confirms` in `sps-provider.yaml`). Only the HTTP to Blaxel is
faked."""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import pytest
from sandbox_provider_spec.v1 import Discovery, SpsError, within
from test_offline import FakeBlaxel

from sps_provider_blaxel import BlaxelProvider

GATED = ("max_lifetime_seconds", "paused_retention_seconds")


def _account(tier: Any = "tier_2", **subscription: Any) -> list[dict[str, Any]]:
    """`GET /v0/accounts` as Blaxel answers it: one account, with owner fields left out."""
    found = {"status": "active", "plan": "free", **subscription}
    if tier is not None:
        found["tier"] = tier
    return [{"metadata": {"id": "acct-1"}, "spec": {"subscription": found}}]


def _provider(
    fake: FakeBlaxel, reply: httpx.Response | None = None, *, drop: bool = False
) -> BlaxelProvider:
    """A provider over `fake`, whose `GET /accounts` answers `reply` (or never arrives)."""

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.host == "api.blaxel.ai" and request.url.path == "/v0/accounts":
            fake.requests.append(request)
            if drop:
                raise httpx.ConnectError("unreachable", request=request)
            if reply is not None:
                return reply
        return fake.handle(request)

    return BlaxelProvider({"api_key": "key-1"}, transport=httpx.MockTransport(handle))


def _discover(provider: BlaxelProvider) -> Discovery:
    return asyncio.run(provider.discovery())


def _facts(discovery: Discovery) -> dict[str, object]:
    return {k: v for k, v in discovery.classes[0].resources.items() if k in GATED}


def _json(body: Any, status: int = 200) -> httpx.Response:
    return httpx.Response(status, json=body)


@pytest.mark.parametrize(
    ("body", "met"),
    [
        (_account("tier_2"), True),
        (_account("tier_3"), True),
        (_account("tier_12", plan="pro"), True),
        (_account("tier_1"), False),
        (_account("tier_0"), False),
        (_account("tier_20x"), False),
        (_account("Tier_2"), False),
        (_account("enterprise"), False),
        (_account(2), False),
        (_account(None), False),
        ([{"metadata": {"id": "acct-1"}, "spec": {"subscription": None}}], False),
        ([{"metadata": {"id": "acct-1"}, "spec": {}}], False),
        ([{"metadata": {"id": "acct-1"}}], False),
        ([], False),
        (_account("tier_2") + _account("tier_2"), False),
        ({"spec": {"subscription": {"tier": "tier_2"}}}, False),
        ("tier_2", False),
    ],
    ids=[
        "tier_2",
        "tier_3",
        "tier_12",
        "tier_1",
        "tier_0",
        "tier_20x",
        "wrong-case",
        "enterprise",
        "number",
        "no-tier",
        "no-subscription",
        "no-spec-fields",
        "no-spec",
        "no-accounts",
        "two-accounts",
        "not-a-list",
        "bare-string",
    ],
)
def test_the_tier_the_account_reads_decides_the_condition_and_the_facts(
    body: Any, met: bool
) -> None:
    fake = FakeBlaxel()
    discovery = _discover(_provider(fake, _json(body)))
    static = BlaxelProvider.static_discovery()
    assert BlaxelProvider.confirmed_conditions(discovery) == (
        {"tier_2_or_higher"} if met else set()
    )
    # At tier 2 the account states what the static discovery states; below it, nothing for the
    # facts that the tier gates, and the ceiling stays named in `unmet_limits`.
    assert _facts(discovery) == (_facts(static) if met else {})
    assert (
        discovery.classes[0].resources["unmet_limits"]
        == static.classes[0].resources["unmet_limits"]
    )
    # An account's discovery never steps outside the static one.
    assert within(discovery, static) == []
    # The region list is read as before, whatever the tier says.
    assert set(discovery.classes[0].unavailable_regions) == {"blaxel:us-was-1", "blaxel:eu-fra-1"}


@pytest.mark.parametrize("status", [401, 403, 404, 429, 500, 503], ids=str)
def test_an_account_that_cannot_be_read_is_not_taken_for_tier_2(status: int) -> None:
    discovery = _discover(_provider(FakeBlaxel(), _json({"code": status, "error": "no"}, status)))
    assert BlaxelProvider.confirmed_conditions(discovery) == frozenset()
    assert _facts(discovery) == {}
    assert within(discovery, BlaxelProvider.static_discovery()) == []


def test_an_account_read_that_does_not_arrive_is_not_taken_for_tier_2() -> None:
    discovery = _discover(_provider(FakeBlaxel(), drop=True))
    assert BlaxelProvider.confirmed_conditions(discovery) == frozenset()
    assert _facts(discovery) == {}


def test_an_account_answer_that_is_not_json_is_not_taken_for_tier_2() -> None:
    reply = httpx.Response(200, text="<html>maintenance</html>")
    discovery = _discover(_provider(FakeBlaxel(), reply))
    assert BlaxelProvider.confirmed_conditions(discovery) == frozenset()
    assert _facts(discovery) == {}


def test_the_tier_is_one_read_of_the_accounts_after_the_region_list() -> None:
    fake = FakeBlaxel()
    _discover(_provider(fake, _json(_account("tier_2"))))
    sent = [f"{r.method} {r.url.path}" for r in fake.requests]
    assert sent == ["GET /v0/workspaces", "GET /v0/locations", "GET /v0/accounts"]


def test_a_key_that_blaxel_refuses_still_fails_discovery_before_the_tier_read() -> None:
    fake = FakeBlaxel()
    provider = BlaxelProvider({"api_key": "wrong"}, transport=httpx.MockTransport(fake.handle))
    with pytest.raises(SpsError) as error:
        _discover(provider)
    assert error.value.code == "unauthenticated"
    assert all(r.url.path != "/v0/accounts" for r in fake.requests)


def test_the_manifest_lists_the_tier_and_the_static_discovery_is_the_tier_2_ceiling() -> None:
    static = BlaxelProvider.static_discovery()
    assert BlaxelProvider.discovery_confirms == ("tier_2_or_higher",)
    assert _facts(static) == {
        "max_lifetime_seconds": "unlimited",
        "paused_retention_seconds": "unlimited",
    }
