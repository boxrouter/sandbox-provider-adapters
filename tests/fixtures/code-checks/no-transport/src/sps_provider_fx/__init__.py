# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
import httpx


def client() -> httpx.AsyncClient:
    return httpx.AsyncClient(base_url="https://api.fx.test")
