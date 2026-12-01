# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: PolyForm-Shield-1.0.0

import httpx
import pytest

from sps_provider_blaxel.wire import failure


@pytest.mark.parametrize(
    "status", [400, 401, 402, 403, 404, 409, 413, 422, 429, 500, 501, 502, 503, 504]
)
def test_http_refusal_keeps_only_upstream_status_in_details(status: int) -> None:
    response = httpx.Response(
        status,
        json={"error": {"message": "Synthetic upstream text"}},
        headers={"x-private": "private-header"},
    )
    error = failure(response, "listing")
    assert error.details == {"upstream_status": status}
