# SPDX-License-Identifier: PolyForm-Shield-1.0.0

import json
from uuid import uuid4

from sandbox_provider_spec.v1 import RunRequest, RunResult, SpsError

from .cloud import Cloud
from .native import file_command, launch, wait
from .transfer import read_bytes

RUN_TIMEOUT_MS = 60_000
OUTPUT_BYTES = 16 * 2**20

# This source runs with the caller's command inside the Box. Cloud only serves
# native execution status over HTTP, so stdout and stderr live in guest files.
_RUN = """
import ctypes
import json
import os
from pathlib import Path
import selectors
import signal
import subprocess
import sys
import time

path = Path(sys.argv[1])
request = json.loads(sys.argv[2])
path.mkdir(mode=0o700, parents=True)

def kill_tree(child):
    try:
        os.killpg(child.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    child.wait(timeout=1)
    deadline = time.monotonic() + 1
    while True:
        descendants = Path("/proc/thread-self/children").read_text().split()
        if not descendants:
            return
        for pid in descendants:
            try:
                os.kill(int(pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
        while True:
            try:
                pid, _ = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                return
            if not pid:
                break
        if time.monotonic() >= deadline:
            raise TimeoutError("command descendants did not exit")
        time.sleep(0.01)

def supervise(stdout, stderr):
    # Subreaping makes descendants that leave the process group our children once
    # their own parent exits. Kill them as well when the command times out.
    if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "could not enable child subreaping")
    # Popen merges missing cwd and missing executable into the same exception.
    if request["cwd"] is not None:
        try:
            os.chdir(request["cwd"])
        except FileNotFoundError:
            sys.exit(44)
        except (OSError, ValueError):
            return 126, False, [False, False]
    try:
        child = subprocess.Popen(
            request["argv"],
            env={**os.environ, **request["env"]},
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            start_new_session=True,
        )
    except FileNotFoundError:
        return 127, False, [False, False]
    except (OSError, ValueError):
        return 126, False, [False, False]

    size = [0, 0]
    truncated = [False, False]
    timed_out = False
    deadline = time.monotonic() + request["timeout_ms"] / 1000
    files = (stdout, stderr)
    with selectors.DefaultSelector() as selector:
        selector.register(child.stdout, selectors.EVENT_READ, 0)
        selector.register(child.stderr, selectors.EVENT_READ, 1)
        while selector.get_map() or child.poll() is None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                if timed_out:
                    break
                timed_out = True
                kill_tree(child)
                deadline = time.monotonic() + 1
                continue
            if not selector.get_map():
                time.sleep(min(remaining, 0.01))
                continue
            for key, _ in selector.select(min(remaining, 0.05)):
                chunk = os.read(key.fd, 65536)
                if not chunk:
                    selector.unregister(key.fileobj)
                    key.fileobj.close()
                    continue
                stream = key.data
                available = request["output_limit_bytes"] - size[stream]
                piece = chunk[:available]
                files[stream].write(piece)
                size[stream] += len(piece)
                truncated[stream] |= len(piece) < len(chunk)
    status = child.poll()
    if status is not None and status < 0:
        status = 128 - status
    return None if timed_out else status, timed_out, truncated

with (path / "stdout").open("wb") as stdout, (path / "stderr").open("wb") as stderr:
    exit_code, timed_out, truncated = supervise(stdout, stderr)
(path / "result.json").write_text(json.dumps([exit_code, timed_out, *truncated]))
"""

_REMOVE_RUN = "from shutil import rmtree; import sys; rmtree(sys.argv[1], ignore_errors=True)"


async def run(cloud: Cloud, box: str, request: RunRequest) -> RunResult:
    if request.user is not None or request.output != "text":
        raise SpsError("unsupported", "BoxLite runs commands as the default image user")
    if not request.argv or not 0 < request.timeout_ms <= RUN_TIMEOUT_MS:
        raise SpsError("invalid_request", "Expected argv and a command timeout up to 60 seconds")
    if not 0 <= request.output_limit_bytes <= OUTPUT_BYTES:
        raise SpsError("invalid_request", "BoxLite supports up to 16 MiB of output per stream")
    directory = "/.sps-boxlite/" + uuid4().hex
    payload = json.dumps(
        {
            "argv": list(request.argv),
            "cwd": request.cwd,
            "env": dict(request.env),
            "timeout_ms": request.timeout_ms,
            "output_limit_bytes": request.output_limit_bytes,
        }
    )
    try:
        execution = await launch(cloud, box, _RUN, directory, payload)
        status = await wait(cloud, execution, request.timeout_ms / 1000 + 15)
        if status.get("exit_code") == 44:
            raise SpsError("not_found", "Working directory does not exist")
        if status.get("exit_code") != 0:
            raise SpsError("provider_error", "BoxLite command supervisor exited unexpectedly")
        result = await read_bytes(cloud, box, directory + "/result.json", 1024)
        exit_code, timed_out, out_cut, err_cut = json.loads(result)
        out = await read_bytes(cloud, box, directory + "/stdout", request.output_limit_bytes)
        err = await read_bytes(cloud, box, directory + "/stderr", request.output_limit_bytes)
        return RunResult(
            exit_code,
            out.decode(errors="replace"),
            err.decode(errors="replace"),
            out_cut,
            err_cut,
            timed_out,
        )
    finally:
        try:
            await file_command(cloud, box, _REMOVE_RUN, directory)
        except SpsError:
            pass
