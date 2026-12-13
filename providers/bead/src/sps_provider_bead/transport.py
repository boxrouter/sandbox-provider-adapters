# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""The Connect JSON framing used by bead's command endpoint."""

from collections.abc import AsyncIterator
import json

import httpx
from sandbox_provider_spec.v1 import SpsError

UNKNOWN = "unknown"
CONNECT_ERRORS = {
    "invalid_argument": "invalid_request", "not_found": "not_found",
    "permission_denied": "forbidden", "unauthenticated": "unauthenticated",
    "failed_precondition": "conflict", "resource_exhausted": "unavailable",
    "unavailable": "unavailable", "deadline_exceeded": "timeout",
}
HTTP_ERRORS = {
    400: "invalid_request", 401: "unauthenticated", 402: "quota_exceeded",
    403: "forbidden", 404: "not_found", 409: "conflict", 413: "too_large",
    429: "rate_limited", 503: "unavailable", 504: "timeout",
}


def check(response: httpx.Response):
    if response.is_success:
        return
    code = HTTP_ERRORS.get(response.status_code, "provider_error")
    raise SpsError(code, f"bead returned HTTP {response.status_code}")


def unavailable(error: httpx.HTTPError) -> SpsError:
    code = "timeout" if isinstance(error, httpx.TimeoutException) else "unavailable"
    return SpsError(code, "bead request did not complete", outcome=UNKNOWN)


def envelope(body: dict) -> bytes:
    payload = json.dumps(body, ensure_ascii=False).encode()
    return b"\x00" + len(payload).to_bytes(4, "big") + payload


async def events(response: httpx.Response) -> AsyncIterator[dict]:
    buffer = bytearray()
    async for chunk in response.aiter_bytes():
        buffer.extend(chunk)
        position = 0
        while len(buffer) - position >= 5:
            flags = buffer[position]
            length = int.from_bytes(buffer[position + 1:position + 5], "big")
            if length > 16 * 1024**2 or flags not in (0, 2):
                raise SpsError("provider_error", "Invalid bead command frame", outcome=UNKNOWN)
            end = position + 5 + length
            if len(buffer) < end:
                break
            message = json.loads(buffer[position + 5:end])
            position = end
            if flags == 2:
                if error := message.get("error"):
                    code = CONNECT_ERRORS.get(error.get("code"), "provider_error")
                    raise SpsError(code, "bead command request failed")
                if len(buffer) != position:
                    raise SpsError("provider_error", "Data after bead command stream", outcome=UNKNOWN)
                return
            yield message["event"]
        del buffer[:position]
    raise SpsError("provider_error", "Incomplete bead command stream", outcome=UNKNOWN)
