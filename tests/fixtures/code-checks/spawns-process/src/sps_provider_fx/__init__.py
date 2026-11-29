# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
import asyncio


async def start() -> None:
    await asyncio.create_subprocess_exec("sh")
