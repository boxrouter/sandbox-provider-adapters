# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""An adapter that does only what the rules allow."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from decimal import Decimal
from typing import TYPE_CHECKING

import httpx
from sandbox_provider_spec.v1 import Provider, SpsError

from sps_provider_fx import __name__ as PACKAGE

if TYPE_CHECKING:
    from datetime import datetime

BASE = "https://api.fx.test/v1"
PRICE = Decimal("0.1")
ID = re.compile(r"^[a-z]+$")


class FxProvider(Provider):
    def __init__(
        self, credentials: Mapping[str, str], *, transport: httpx.AsyncBaseTransport | None = None
    ) -> None:
        super().__init__(credentials)
        self._http = httpx.AsyncClient(base_url=BASE, transport=transport)

    @staticmethod
    def parse(text: str, since: datetime | None = None) -> object:
        return json.loads(text)

    async def get(self, path: str) -> httpx.Response:
        try:
            return await self._http.get(f"{BASE}/{path}")
        except httpx.HTTPError:
            raise SpsError("unavailable", f"{PACKAGE} is unreachable") from None
