import asyncio
import json

import httpx
import pytest
from sandbox_provider_spec.matcher import declared_fit
from sandbox_provider_spec.v1 import CreateRequest, SpsError, to_json

from sps_provider_boxlite import BoxLiteProvider, _create_body


@pytest.mark.parametrize(
    ("resources", "cpu", "memory"),
    [
        ({}, 1, 2048),
        ({"cpu_min": 0.5, "memory_min_mib": 512}, 0.5, 512),
        ({"cpu_min": 2, "memory_min_mib": 4096}, 2, 4096),
        ({"cpu_min": 2, "memory_min_mib": 8192}, 2, 8192),
        ({"cpu_min": 16, "memory_min_mib": 32768}, 16, 32768),
        ({"cpu_min": 0.01, "memory_min_mib": 1}, 0.125, 128),
        ({"cpu_min": 0.125}, 0.125, 128),
        ({"cpu_min": 0.1251}, 0.25, 128),
        ({"cpu_min": 0.375}, 0.375, 128),
        ({"cpu_min": 0.999}, 1, 128),
        ({"cpu_min": 1.001}, 1.125, 128),
        ({"cpu_min": 15.999}, 16, 128),
        ({"memory_min_mib": 4097}, 0.125, 4097),
    ],
)
def test_resource_floors(resources, cpu, memory):
    body = _create_body(CreateRequest(resources=resources))
    assert body["cpus"] == cpu
    assert body["memory_mib"] == memory


@pytest.mark.parametrize(
    ("resources", "code"),
    [
        ({"cpu_min": 16.001}, "unsupported"),
        ({"memory_min_mib": 32769}, "unsupported"),
        ({"gpu_count": 1}, "unsupported"),
        ({"disk_min_mib": 10}, "unsupported"),
        ({"cpu": 2, "memory_mib": 4096}, "unsupported"),
        ({"cpu_min": 0}, "invalid_request"),
        ({"cpu_min": True}, "invalid_request"),
        ({"cpu_min": "2"}, "invalid_request"),
        ({"cpu_min": float("nan")}, "invalid_request"),
        ({"cpu_min": float("inf")}, "invalid_request"),
        ({"memory_min_mib": False}, "invalid_request"),
        ({"memory_min_mib": -1}, "invalid_request"),
        ({"memory_min_mib": 128.5}, "invalid_request"),
    ],
)
def test_refuse_invalid_or_unavailable_resources(resources, code):
    with pytest.raises(SpsError) as error:
        _create_body(CreateRequest(resources=resources))
    assert error.value.code == code


@pytest.fixture
def discovery():
    def identity(request):
        assert request.url.path == "/v1/me"
        return httpx.Response(200, json={"path_prefix": "org"})

    async def discover():
        adapter = BoxLiteProvider({"api_key": "offline"}, transport=httpx.MockTransport(identity))
        try:
            return await adapter.discovery()
        finally:
            await adapter.aclose()

    return asyncio.run(discover())


def test_discovery_wire_contract(discovery):
    document = to_json(discovery)
    assert document["spec_version"] == "1.1"
    assert document["limits"]["cost_final_within_seconds"] == 600
    sandbox = document["classes"][0]
    assert sandbox["ready"] is False
    assert sandbox["lifetime_enforced_by"] == "router"
    assert sandbox["lifetime_timer"] == {
        "enforced_by": "router",
        "counts_paused_time": True,
        "at_end": "destroyed",
    }


def test_discovery_matches_only_sizes_within_confirmed_limits(discovery):
    resources = to_json(discovery.classes[0])["resources"]
    assert resources["default_size"] == {"cpu": 1, "memory_mib": 2048}
    assert resources["sizes"] == [{"cpu": [0.125, 16], "memory_mib": [128, 32768]}]
    declaration = {
        "spec": "sandbox-provider-spec/0.1",
        "provider": "boxlite",
        "verified": {"sdks": {"httpx": "0.28.1"}},
        "resources": resources,
        "gates": {},
    }

    def matches(cpu, memory, *conditions):
        request = {"resources": {"cpu_min": cpu, "memory_min_mib": memory}}
        return declared_fit(request, [declaration], met_needs=conditions)["compatible"]

    assert matches(1, 2048) == ["boxlite"]
    assert not matches(2, 4096)
    assert matches(2, 4096, "above_payg_size") == ["boxlite"]
    assert not matches(4, 8192, "above_payg_size")
    assert matches(16, 32768, "above_payg_size", "above_starter_size") == ["boxlite"]


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        (
            "Requested resources exceed per-box limits: cpu 8 exceeds the per-box limit of 2",
            "quota_exceeded",
        ),
        ("Unrelated request validation failure", "invalid_request"),
    ],
)
def test_cloud_size_denial_does_not_retry_at_a_smaller_size(message, expected):
    creates = []

    def route(request):
        if request.url.path == "/v1/me":
            return httpx.Response(200, json={"path_prefix": "org"})
        assert request.method == "POST" and request.url.path == "/v1/org/boxes"
        creates.append(json.loads(request.content))
        return httpx.Response(400, json={"message": message})

    async def scenario():
        adapter = BoxLiteProvider({"api_key": "offline"}, transport=httpx.MockTransport(route))
        try:
            with pytest.raises(SpsError) as error:
                await adapter.create(
                    CreateRequest(resources={"cpu_min": 8, "memory_min_mib": 16384}),
                    idempotency_key="large-box",
                )
            assert error.value.code == expected
            assert message not in str(error.value)
        finally:
            await adapter.aclose()

    asyncio.run(scenario())
    assert [(body["cpus"], body["memory_mib"]) for body in creates] == [(8, 16384)]
