# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""How long Blaxel says it waits in each operation (`max_s` in `wire-budget.json`), recomputed
from the constants its code waits with.

A declared number is the longest the package ITSELF can take on its longest code path, on a cold
process, in whole seconds rounded up; Core cuts a call at it. These tests fail when a wait
constant changes and the declaration does not follow. A literal client timeout in the code is
written here once as a constant with where it is; this file does not catch a NEW loop with a
constant of its own.
"""

from __future__ import annotations

import json
import math
from pathlib import Path

BUDGET = json.loads((Path(__file__).parents[1] / "wire-budget.json").read_text())["operations"]


def declared(operation: str) -> int:
    return int(BUDGET[operation]["max_s"])


from sps_provider_blaxel import (
    _DEPLOY_WAIT_S,
    _POLL_S,
    _STANDBY_POLL_CAP_S,
    _STANDBY_WAIT_S,
    _WAKE_WAIT_S,
    _YOUNG_S,
)

CALL = 60.0  # `httpx.Timeout(60.0, connect=10.0)`, __init__.py:187: the bound of every call
WORKSPACE = CALL  # a cold process reads the workspace first (any call)
RUNTIME_URL = CALL  # and then the sandbox's runtime URL (a runtime call)


def _deployed() -> float:
    return _DEPLOY_WAIT_S + _POLL_S + CALL  # the wait for DEPLOYED, its last read included


def test_create_is_the_prepared_image_reads_the_replay_the_wait_and_the_cold_reads() -> None:
    image = 2 * CALL  # the image record and the image
    replay = CALL + CALL + _deployed()  # the POST, then the replay read, then the wait
    assert math.ceil(WORKSPACE + image + replay) == declared("create")


def test_pause_is_the_wake_wait_the_young_wait_the_post_and_the_standby_window() -> None:
    # The record is read first, and a cold process reads the workspace before that; both are inside
    # the wake wait's window, which starts before the first read. Its last passing check is one pause
    # before the window ends: it sleeps once more and reads once more (CALL).
    wake = (_WAKE_WAIT_S - _STANDBY_POLL_CAP_S) + _STANDBY_POLL_CAP_S + CALL
    # then the wait for a sandbox's first 10 s, the standby POST (the address is known by then), and
    # the window of the standby: its last passing check can send the resend (CALL), sleep once more
    # and read once more (CALL).
    window = (_STANDBY_WAIT_S - _STANDBY_POLL_CAP_S) + CALL + _STANDBY_POLL_CAP_S + CALL
    assert math.ceil(wake + _YOUNG_S + CALL + window) == declared("pause")


def test_resume_is_the_call_the_record_read_after_a_404_and_the_cold_reads() -> None:
    assert math.ceil(CALL + CALL + WORKSPACE + RUNTIME_URL) == declared("resume")


def test_destroy_and_extend_are_their_calls_and_the_cold_reads() -> None:
    assert math.ceil(CALL + WORKSPACE) == declared("destroy")
    assert math.ceil(CALL + CALL + WORKSPACE) == declared("lifetime_extend")  # read, write
