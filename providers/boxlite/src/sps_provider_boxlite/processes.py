# SPDX-License-Identifier: PolyForm-Shield-1.0.0

import json
from datetime import UTC, datetime
from uuid import uuid4

from sandbox_provider_spec.v1 import OutputChunk, OutputPage, Process, ProcessStartRequest, SpsError

from .cloud import Cloud, timestamp
from .native import file_command, launch, wait
from .transfer import read_bytes

RETAINED_BYTES = 2**20
RETENTION_SECONDS = 600
WAIT_MS = 30_000
_ROOT = "/.sps-boxlite/processes/"
_REMOVE_PAGE = "from pathlib import Path; import sys; Path(sys.argv[1]).unlink(missing_ok=True)"

# Write the process status and bounded output in one SQLite transaction. Readers
# use a snapshot so their cursor never includes bytes overwritten mid-read.
_GUEST = r'''
import codecs
import json
import os
from pathlib import Path
import selectors
from shutil import rmtree
import sqlite3
import subprocess
import sys
import time

operation, path, parameters = sys.argv[1:]
path = Path(path)
options = json.loads(parameters)
db_path = path / "output.sqlite3"
CWD_NOT_FOUND = b"D"


def state_at(db):
    return json.loads(db.execute("SELECT body FROM state").fetchone()[0])


def put_state(db, state):
    db.execute("UPDATE state SET body = ?", (json.dumps(state),))


def prune(retention):
    cutoff = time.time() - retention
    for directory in path.parent.iterdir():
        db_file = directory / "output.sqlite3"
        if not db_file.is_file() or db_file.stat().st_mtime > cutoff:
            continue
        try:
            with sqlite3.connect(f"file:{db_file}?mode=ro", uri=True) as db:
                ended = state_at(db)["ended_at"]
        except sqlite3.Error:
            continue
        if ended is not None and ended <= cutoff:
            rmtree(directory, ignore_errors=True)


def supervise(ready):
    state = {"offsets": [0, 0], "closed": [False, False], "exit_code": None, "ended_at": None}
    db = sqlite3.connect(db_path)
    db.executescript("""
      PRAGMA journal_mode=WAL;
      CREATE TABLE state (body TEXT);
      CREATE TABLE output (stream INTEGER, start INTEGER, end INTEGER, chunk BLOB,
                           PRIMARY KEY(stream, start));
    """)
    try:
        if options["cwd"] is not None:
            try:
                os.chdir(options["cwd"])
            except FileNotFoundError:
                db.close()
                os.write(ready, CWD_NOT_FOUND)
                return
        child = subprocess.Popen(
            options["argv"], env={**os.environ, **options["env"]},
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
    except (OSError, ValueError) as error:
        state.update(closed=[True, True], exit_code=127 if isinstance(error, FileNotFoundError)
                     else 126, ended_at=time.time())
        child = None
    with db:
        db.execute("INSERT INTO state VALUES (?)", (json.dumps(state),))
    os.write(ready, b"1")
    os.close(ready)
    if child is None:
        db.close()
        return

    with selectors.DefaultSelector() as selector:
        selector.register(child.stdout, selectors.EVENT_READ, 0)
        selector.register(child.stderr, selectors.EVENT_READ, 1)
        while state["exit_code"] is None or selector.get_map():
            events = selector.select(0.1) if selector.get_map() else ()
            if not selector.get_map():
                time.sleep(0.1)
            change = bool(events)
            with db:
                for key, _ in events:
                    stream = key.data
                    chunk = os.read(key.fd, 65536)
                    if not chunk:
                        selector.unregister(key.fileobj)
                        key.fileobj.close()
                        state["closed"][stream] = True
                        continue
                    start = state["offsets"][stream]
                    end = start + len(chunk)
                    db.execute("INSERT INTO output VALUES (?, ?, ?, ?)", (stream, start, end, chunk))
                    db.execute("DELETE FROM output WHERE stream = ? AND end <= ?",
                               (stream, end - options["retained"]))
                    state["offsets"][stream] = end
                status = child.poll()
                if state["exit_code"] is None and status is not None:
                    state["exit_code"] = status if status >= 0 else 128 - status
                    state["ended_at"] = time.time()
                    change = True
                if change:
                    put_state(db, state)
            if state["ended_at"] is not None and time.time() - state["ended_at"] >= options["retention"]:
                break
    db.close()


def start():
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    prune(options["retention"])
    path.mkdir(mode=0o700)
    receiver, ready = os.pipe()
    pid = os.fork()
    if pid:
        os.close(ready)
        started = os.read(receiver, 1)
        os.close(receiver)
        if started == CWD_NOT_FOUND:
            rmtree(path, ignore_errors=True)
            return 44
        return 0 if started == b"1" else 1
    os.close(receiver)
    os.setsid()
    with open(os.devnull, "r+b", buffering=0) as null:
        for fd in (0, 1, 2):
            os.dup2(null.fileno(), fd)
    try:
        supervise(ready)
    finally:
        os._exit(0)


def page_for(db):
    state = state_at(db)
    ended = state["ended_at"]
    if ended is not None and time.time() - ended >= options["retention"]:
        return None
    offsets = []
    closed = []
    chunks = []
    gap = False
    for stream, (requested, end) in enumerate(zip(options["cursor"], state["offsets"])):
        if requested > end:
            return {"bad_cursor": True}
        start = max(requested, end - options["retained"])
        gap |= start > requested
        limit = min(start + 65536, end)
        parts = db.execute(
            "SELECT start, end, chunk FROM output WHERE stream = ? AND end > ? AND start < ? ORDER BY start",
            (stream, start, limit),
        )
        block = b"".join(chunk[max(0, start - low):min(high, limit) - low]
                         for low, high, chunk in parts)
        complete = state["closed"][stream] and limit == end
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        data = decoder.decode(block, final=complete)
        offset = start + len(block) - len(decoder.getstate()[0])
        offsets.append(offset)
        closed.append(complete and offset == end)
        if data:
            chunks.append((stream, data))
    return {"offsets": offsets, "closed": closed, "chunks": chunks, "gap": gap,
            "exit_code": state["exit_code"]}


def page():
    if not db_path.is_file():
        return 44
    db = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    deadline = time.monotonic() + options["wait_ms"] / 1000
    while True:
        db.execute("BEGIN")
        output = page_for(db)
        db.rollback()
        if output is None:
            db.close()
            return 44
        if (output.get("bad_cursor") or output["chunks"] or output["gap"]
                or output["exit_code"] is not None or time.monotonic() >= deadline):
            break
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    db.close()
    Path(options["result"]).write_text(json.dumps(output))
    return 0


sys.exit(start() if operation == "start" else page())
'''


def _cursor_offsets(cursor: str | None) -> tuple[int, int]:
    if cursor is None:
        return (0, 0)
    stdout, _, stderr = cursor.partition(".")
    if any(
        not value.isascii() or not value.isdecimal() or len(value) > 18
        for value in (stdout, stderr)
    ):
        raise SpsError("invalid_request", "Invalid BoxLite process cursor")
    return int(stdout), int(stderr)


async def start(cloud: Cloud, box: str, sandbox_id: str, request: ProcessStartRequest) -> Process:
    if request.stdin or request.user is not None:
        raise SpsError(
            "unsupported", "BoxLite starts processes with closed input as the image user"
        )
    if not request.argv:
        raise SpsError("invalid_request", "Expected a process argv")
    process_id = uuid4().hex
    options = json.dumps(
        {
            "argv": list(request.argv),
            "cwd": request.cwd,
            "env": dict(request.env),
            "retained": RETAINED_BYTES,
            "retention": RETENTION_SECONDS,
        }
    )
    execution = await launch(cloud, box, _GUEST, "start", _ROOT + process_id, options)
    state = await wait(cloud, execution)
    if state.get("exit_code") == 44:
        raise SpsError("not_found", "Working directory does not exist")
    if state.get("exit_code") != 0:
        raise SpsError("provider_error", "BoxLite could not start the process supervisor")
    started = state.get("started_at")
    return Process(process_id, sandbox_id, timestamp(started) if started else datetime.now(UTC))


async def output(
    cloud: Cloud, box: str, process_id: str, cursor: str | None, wait_ms: int
) -> OutputPage:
    if len(process_id) != 32 or any(ch not in "0123456789abcdef" for ch in process_id):
        raise SpsError("not_found", "BoxLite process does not exist")
    if not 0 <= wait_ms <= WAIT_MS:
        raise SpsError("invalid_request", "Process output wait must be between 0 and 30 seconds")
    path = _ROOT + process_id
    result_path = path + "/page-" + uuid4().hex
    options = json.dumps(
        {
            "cursor": _cursor_offsets(cursor),
            "wait_ms": wait_ms,
            "retained": RETAINED_BYTES,
            "retention": RETENTION_SECONDS,
            "result": result_path,
        }
    )
    execution = await launch(cloud, box, _GUEST, "page", path, options)
    try:
        state = await wait(cloud, execution, wait_ms / 1000 + 15)
        if state.get("exit_code") == 44:
            raise SpsError("not_found", "BoxLite process does not exist")
        if state.get("exit_code") != 0:
            raise SpsError("provider_error", "BoxLite could not read process output")
        result = json.loads(await read_bytes(cloud, box, result_path, 2 * 2**20))
        if result.get("bad_cursor"):
            raise SpsError("invalid_request", "BoxLite process cursor is past the available output")
        out, err = result["offsets"]
        stdout_closed, stderr_closed = result["closed"]
        exit_code = result["exit_code"]
        return OutputPage(
            chunks=[
                OutputChunk("stdout" if stream == 0 else "stderr", text)
                for stream, text in result["chunks"]
            ],
            next_cursor=f"{out}.{err}",
            gap=result["gap"],
            stdout_closed=stdout_closed,
            stderr_closed=stderr_closed,
            state="running" if exit_code is None else "exited",
            exit_code=exit_code,
        )
    finally:
        try:
            await file_command(cloud, box, _REMOVE_PAGE, result_path)
        except SpsError:
            pass
