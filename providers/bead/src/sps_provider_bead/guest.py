# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""Programs passed to Python inside the caller's bead sandbox."""

SUPERVISOR = r"""
import base64
import codecs
import json
import os
import selectors
import signal
import sqlite3
import subprocess
import sys
import time
from pathlib import Path


def expire_session(session):
    try:
        os.killpg(session, signal.SIGKILL)
    except ProcessLookupError:
        pass
    # Find jobs that changed process group within the same session. pidfds
    # ensure a disappearing process cannot be replaced between check and kill.
    for _ in range(4):
        found = False
        for name in os.listdir("/proc"):
            if not name.isdecimal():
                continue
            try:
                pid = int(name)
                if os.getsid(pid) != session:
                    continue
                fd = os.pidfd_open(pid)
                try:
                    stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
                    if stat[0] != "Z" and int(stat[3]) == session:
                        signal.pidfd_send_signal(fd, signal.SIGKILL)
                        found = True
                finally:
                    os.close(fd)
            except (FileNotFoundError, ProcessLookupError, PermissionError):
                pass
        if not found:
            break
        time.sleep(0.01)


def capture(command, timeout, limit, directory):
    try:
        child = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, start_new_session=True)
    except FileNotFoundError:
        print(json.dumps({"code": 127, "output": ["", ""], "truncated": [False, False]}))
        return
    except PermissionError:
        print(json.dumps({"code": 126, "output": ["", ""], "truncated": [False, False]}))
        return

    deadline = None if directory else time.monotonic() + timeout
    streams = (child.stdout, child.stderr)
    buffers = [bytearray(), bytearray()]
    offsets = [0, 0]
    closed = [False, False]
    decoders = [codecs.getincrementaldecoder("utf-8")("replace") for _ in streams]
    database = None
    if directory:
        directory.mkdir(parents=True, mode=0o700)
        database = sqlite3.connect(directory / "output", timeout=5)
        database.executescript(
            "CREATE TABLE output (stream INTEGER, first INTEGER, last INTEGER, data TEXT,"
            " PRIMARY KEY(stream, first));"
            "CREATE TABLE state (code INTEGER, ended REAL, out_closed INTEGER, err_closed INTEGER);"
            "INSERT INTO state VALUES (NULL, NULL, 0, 0);"
        )
        print("ready", flush=True)

    def consume(stream, data):
        if database is None:
            buffers[stream].extend(data[:max(0, limit + 1 - len(buffers[stream]))])
            return
        text = decoders[stream].decode(data, final=not data)
        with database:
            if text:
                start = offsets[stream]
                end = start + len(text.encode("utf-8"))
                database.execute("INSERT INTO output VALUES (?, ?, ?, ?)", (stream, start, end, text))
                database.execute("DELETE FROM output WHERE stream = ? AND last <= ?",
                                 (stream, end - limit * 3))
                offsets[stream] = end
            if not data:
                database.execute("UPDATE state SET out_closed = ?, err_closed = ?", closed)

    timed_out = False
    with selectors.DefaultSelector() as selector:
        for index, pipe in enumerate(streams):
            selector.register(pipe, selectors.EVENT_READ, index)
        while child.poll() is None:
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                expire_session(child.pid)
                timed_out = True
                break
            wait = min(0.05, remaining) if remaining is not None else 0.05
            for key, _ in selector.select(wait):
                data = os.read(key.fd, 65536)
                if not data:
                    selector.unregister(key.fileobj)
                    closed[key.data] = True
                consume(key.data, data)

        # The leader's exit ends the command even if descendants still have a pipe
        # open. Drain the bytes already available without waiting for those writers.
        for _ in range(16):
            ready = selector.select(0)
            if not ready:
                break
            for key, _ in ready:
                data = os.read(key.fd, 65536)
                if not data:
                    selector.unregister(key.fileobj)
                    closed[key.data] = True
                consume(key.data, data)
        for key in list(selector.get_map().values()):
            closed[key.data] = True
            consume(key.data, b"")

    code = child.wait(timeout=1) if timed_out else child.returncode
    code = 128 - code if code < 0 else code
    for pipe in streams:
        pipe.close()
    if database:
        with database:
            database.execute("UPDATE state SET code = ?, ended = ?", (code, time.time()))
        database.close()
    else:
        print(json.dumps({
            "code": None if timed_out else code,
            "timed_out": timed_out,
            "truncated": [len(data) > limit for data in buffers],
            "output": [base64.b64encode(data[:limit]).decode() for data in buffers],
        }))


mode, value, limit, cwd, *command = sys.argv[1:]
if cwd:
    try:
        os.chdir(cwd)
    except (FileNotFoundError, NotADirectoryError):
        print('{"error":"cwd"}' if mode == "run" else "cwd", flush=True)
        sys.exit(0)
if mode == "run":
    capture(command, float(value), int(limit), None)
elif mode == "process":
    capture(command, None, int(limit), Path(value))
"""

READ_PROCESS = r"""
import json
import shutil
import sqlite3
import sys
import time
from pathlib import Path

directory = Path(sys.argv[1])
cursor = [int(value) for value in sys.argv[2:4]]
until = time.monotonic() + float(sys.argv[4])
retention = int(sys.argv[5])
file = directory / "output"
if not file.is_file():
    print("null")
    sys.exit(0)
with sqlite3.connect(file, timeout=5) as database:
    while True:
        code, ended, out_closed, err_closed = database.execute("SELECT code, ended, out_closed, err_closed FROM state").fetchone()
        if ended is not None and time.time() - ended >= retention:
            shutil.rmtree(directory, ignore_errors=True)
            print("null")
            break
        chunks = []
        gap = False
        for stream, offset in enumerate(cursor):
            rows = database.execute(
                "SELECT first, last, data FROM output WHERE stream = ? AND last > ?"
                " ORDER BY first LIMIT 4", (stream, offset)
            )
            for first, last, data in rows:
                gap |= first > offset
                chunks.append([stream, data])
                offset = last
            cursor[stream] = offset
        if chunks or code is not None or time.monotonic() >= until:
            print(json.dumps([chunks, cursor, gap, out_closed, err_closed, code]))
            break
        time.sleep(0.05)
"""
