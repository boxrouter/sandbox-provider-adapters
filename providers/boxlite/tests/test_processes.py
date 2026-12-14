import json
import subprocess
import sys
import time

from sps_provider_boxlite.processes import _GUEST


def _guest(operation, job, options):
    subprocess.run(
        [sys.executable, "-c", _GUEST, operation, str(job), json.dumps(options)],
        check=True,
        timeout=5,
    )


def test_process_output_reports_discarded_prefix_and_keeps_utf8(tmp_path):
    job = tmp_path / "process"
    result_file = job / "result"
    retained = 32
    options = {"retention": 600, "retained": retained}
    _guest(
        "start",
        job,
        {
            **options,
            "argv": [
                sys.executable,
                "-c",
                "import sys; print(128 * 'a' + '尾'); print('err', file=sys.stderr); sys.exit(7)",
            ],
            "cwd": None,
            "env": {},
        },
    )
    for _ in range(10):
        _guest(
            "page",
            job,
            {**options, "cursor": [0, 0], "wait_ms": 0, "result": str(result_file)},
        )
        result = json.loads(result_file.read_text())
        if result["exit_code"] is not None and all(result["closed"]):
            break
        time.sleep(0.05)
    assert result == {
        "closed": [True, True],
        "chunks": [[0, "a" * 28 + "尾\n"], [1, "err\n"]],
        "exit_code": 7,
        "gap": True,
        "offsets": [132, 4],
    }
