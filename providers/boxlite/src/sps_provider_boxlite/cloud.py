# SPDX-License-Identifier: PolyForm-Shield-1.0.0

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from urllib.parse import quote

import httpx
from sandbox_provider_spec.v1 import SpsError


def timestamp(value: str) -> datetime:
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError("BoxLite Cloud timestamps require a timezone")
    return result.astimezone(UTC)


def segment(value: str) -> str:
    if not value or value in (".", ".."):
        raise SpsError("invalid_request", "Invalid BoxLite identifier")
    return quote(value, safe="")


def check_response(response: httpx.Response) -> None:
    status = response.status_code
    if 200 <= status < 300:
        return
    try:
        detail = response.json()
    except ValueError:
        detail = None
    upstream_code = detail.get("code") if isinstance(detail, dict) else None
    message = detail.get("message") if isinstance(detail, dict) else None
    if upstream_code in ("idempotency_request_mismatch", "idempotency_in_progress"):
        code = "conflict"
    elif upstream_code == "idempotency_outcome_unknown":
        code = "unavailable"
    elif (
        status == 400
        and isinstance(message, str)
        and message.startswith("Requested resources exceed per-box limits:")
    ):
        # Cloud currently sends this plan denial as a 400 without a dedicated code.
        code = "quota_exceeded"
    else:
        code = {
            400: "invalid_request",
            401: "unauthenticated",
            402: "quota_exceeded",
            403: "forbidden",
            404: "not_found",
            408: "timeout",
            409: "conflict",
            413: "too_large",
            422: "unsupported",
            429: "rate_limited",
            503: "unavailable",
            504: "timeout",
        }.get(status, "provider_error")
    delay = response.headers.get("Retry-After", "")
    retry_after = int(delay) if delay.isascii() and delay.isdecimal() and len(delay) < 10 else None
    raise SpsError(
        code,
        f"BoxLite Cloud returned HTTP {status}",
        outcome="unknown" if code in ("provider_error", "unavailable", "timeout") else "failed",
        retry_after_seconds=retry_after,
    )


def response_document(response: httpx.Response) -> dict[str, Any]:
    try:
        document = response.json(parse_float=Decimal)
        if isinstance(document, dict):
            return document
    except ValueError:
        pass
    raise SpsError(
        "provider_error", "BoxLite Cloud returned an invalid document", outcome="unknown"
    )


class Cloud:
    def __init__(self, api_key: str, transport: httpx.AsyncBaseTransport | None) -> None:
        self.http = httpx.AsyncClient(
            base_url="https://api.boxlite.ai/v1/",
            transport=transport,
            headers={"Authorization": f"Bearer {api_key}", "Accept": "application/json"},
            timeout=httpx.Timeout(60, connect=10),
            follow_redirects=False,
            trust_env=False,
        )
        self._boxes: str | None = None

    async def boxes(self) -> str:
        if self._boxes is None:
            identity = await self.document("GET", "me")
            prefix = identity.get("path_prefix")
            if not isinstance(prefix, str) or not prefix:
                raise SpsError("provider_error", "BoxLite Cloud did not return an organization")
            self._boxes = f"{segment(prefix)}/boxes"
        return self._boxes

    async def box(self, sandbox_id: str) -> str:
        return f"{await self.boxes()}/{segment(sandbox_id)}"

    async def request(
        self, method: str, path: str, *, allow: tuple[int, ...] = (), **kwargs: Any
    ) -> httpx.Response:
        try:
            response = await self.http.request(method, path, **kwargs)
        except httpx.TimeoutException:
            raise SpsError("timeout", "BoxLite Cloud did not answer", outcome="unknown") from None
        except httpx.HTTPError:
            raise SpsError(
                "unavailable", "BoxLite Cloud is unreachable", outcome="unknown"
            ) from None
        if response.status_code not in allow:
            check_response(response)
        return response

    async def document(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        response = await self.request(method, path, **kwargs)
        return response_document(response)
