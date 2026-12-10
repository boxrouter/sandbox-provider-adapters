import json
import subprocess
import sys

import pytest

from sps_provider_boxlite.commands import _RUN


@pytest.mark.skipif(sys.platform != "linux", reason="the Cloud guest runs on Linux")
def test_command_timeout_kills_a_child_that_started_a_new_session(tmp_path):
    job = tmp_path / "job"
    escaped = tmp_path / "escaped"
    marker = tmp_path / "child-survived"
    grandchild = (
        "from pathlib import Path; import sys,time; "
        "Path(sys.argv[1]).touch(); time.sleep(1); Path(sys.argv[2]).touch()"
    )
    command = (
        "import subprocess,sys,time; "
        "subprocess.Popen([sys.executable, '-c', sys.argv[1], *sys.argv[2:]], "
        "start_new_session=True); time.sleep(10)"
    )
    request = {
        "argv": [sys.executable, "-c", command, grandchild, str(escaped), str(marker)],
        "timeout_ms": 650,
        "output_limit_bytes": 1024,
        "cwd": None,
        "env": {},
    }
    subprocess.run(
        [sys.executable, "-c", _RUN, str(job), json.dumps(request)],
        check=True,
        timeout=4,
    )
    assert escaped.exists()
    assert json.loads((job / "result.json").read_text()) == [None, True, False, False]
    # The supervisor returns after it reaps the detached child, which already wrote
    # the first marker. The second write can only happen if the child survives.
    assert not marker.exists()
