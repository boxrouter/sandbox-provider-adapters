# SPDX-License-Identifier: PolyForm-Shield-1.0.0

import asyncio
from time import monotonic
from typing import Any

from sandbox_provider_spec.v1 import SpsError

from .cloud import Cloud, segment


async def launch(cloud: Cloud, box: str, code: str, *args: str) -> str:
    response = await cloud.document(
        "POST",
        box + "/exec",
        json={"command": "/usr/local/bin/python3", "args": ["-I", "-c", code, *args]},
    )
    return f"{box}/executions/{segment(response['execution_id'])}"


async def wait(cloud: Cloud, execution: str, seconds: float = 15) -> dict[str, Any]:
    deadline = monotonic() + seconds
    while True:
        remaining = deadline - monotonic()
        if remaining <= 0:
            break
        try:
            async with asyncio.timeout(remaining):
                state = await cloud.document("GET", execution)
        except TimeoutError:
            break
        if state["status"] != "running":
            return state
        await asyncio.sleep(min(0.25, remaining))
    raise SpsError("timeout", "BoxLite did not report execution completion", outcome="unknown")


async def file_command(cloud: Cloud, box: str, code: str, *args: str, seconds: float = 15) -> None:
    execution = await launch(cloud, box, code, *args)
    state = await wait(cloud, execution, seconds)
    if state.get("exit_code") == 42:
        raise SpsError("invalid_request", "File destination is a directory")
    if state.get("exit_code") != 0:
        raise SpsError("provider_error", "BoxLite could not complete the file operation")
