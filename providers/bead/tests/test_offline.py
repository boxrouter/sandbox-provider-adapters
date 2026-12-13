# SPDX-License-Identifier: PolyForm-Shield-1.0.0

import asyncio
from decimal import Decimal

import httpx

from sps_provider_bead import BeadProvider


def test_cost_follows_cursor_and_excludes_reconciliation():
    def posting(amount, reconciliation_only=False):
        return {
            "charge_usd": amount,
            "observed_from_unix_ms": 1000,
            "observed_until_unix_ms": 2000,
            "reconciliation_only": reconciliation_only,
        }

    def serve(request):
        assert request.url.host == "api.bead.run"
        assert request.url.path == "/billing/usage"
        assert request.url.params["sandbox_id"] == "test-sandbox"
        cursor = request.url.params.get("after_posting_id")
        pages = {
            None: ([posting("0.01")], 10),
            "10": ([posting("0.99", reconciliation_only=True), posting("0.002")], 30),
            "30": ([], None),
        }
        postings, next_cursor = pages[cursor]
        return httpx.Response(
            200, headers={"date": "Thu, 01 Jan 1970 00:00:05 GMT"},
            json={"postings": postings, "next_after_posting_id": next_cursor,
                  "sandbox_status": "final"},
        )

    async def walk():
        provider = BeadProvider({"api_key": "fixture"}, transport=httpx.MockTransport(serve))
        try:
            cost = await provider.cost("test-sandbox")
            assert cost.status == "final"
            assert cost.source == "reported"
            assert cost.total_usd == Decimal("0.012")
            assert cost.lines[0].start.timestamp() == 1
            assert cost.as_of.timestamp() == 2
        finally:
            await provider.aclose()

    asyncio.run(walk())


def test_list_encodes_label_values_and_hides_provider_metadata():
    def serve(request):
        from urllib.parse import parse_qs

        assert parse_qs(request.url.params["metadata"]) == {
            "sps.provider": ["bead"], "sps.label.team/name": ["a&b=c + ☃"],
        }
        return httpx.Response(200, headers={"x-next-token": "next"}, json=[{
            "sandboxID": "box", "state": "running", "templateID": "base",
            "cpuCount": 2, "memoryMB": 4096,
            "startedAt": "2030-01-01T00:00:00Z", "endAt": "2030-01-01T00:05:00Z",
            "metadata": {"sps.provider": "bead", "sps.label.team/name": "a&b=c + ☃"},
        }])

    async def walk():
        provider = BeadProvider({"api_key": "fixture"}, transport=httpx.MockTransport(serve))
        try:
            page = await provider.list(labels={"team/name": "a&b=c + ☃"})
            assert page.next_cursor == "next"
            assert page.sandboxes[0].labels == {"team/name": "a&b=c + ☃"}
        finally:
            await provider.aclose()

    asyncio.run(walk())
