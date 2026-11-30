"""The live suite's tester comes from a released spec, never the pull request's vendored wheel.

`live.yml` once ran `sandbox-provider-spec test` from `pr/providers/<p>`'s environment, where
`uv sync` had already installed the folder's `vendor/` wheel: the `uv pip install` that followed
was a no-op, so a pull request chose the spec that judged it. These tests fail when the workflow
runs the tester from the folder's environment again, and cover the scripts that keep every spec
wheel a published release.
"""

import hashlib
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parent.parent


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


wheel_tool = _load("latest_spec_wheel")
wheel_check = _load("check_spec_wheels")


def workflow() -> dict:
    return yaml.safe_load((ROOT / ".github" / "workflows" / "live.yml").read_text())


def steps(name: str) -> dict:
    job = workflow()["jobs"][name]
    return {step.get("name", ""): step for step in job["steps"]}


def test_the_tester_runs_from_its_own_environment_not_the_provider_project() -> None:
    run = steps("live")["Run the tester against the served adapter"]["run"]
    # Everything after `set +e` is the tester invocation itself; the token encode above it
    # deliberately stays on the provider's environment, whose serve decodes the token.
    invocation = run.split("set +e", 1)[1]
    assert '"$RUNNER_TEMP/tester/bin/python" -m sandbox_provider_spec' in invocation
    assert '--project' not in invocation


def test_the_tester_environment_installs_the_newest_release_wheel() -> None:
    run = steps("live")["Install the provider and the tester"]["run"]
    assert "latest_spec_wheel.py" in run
    assert 'uv venv "$RUNNER_TEMP/tester"' in run
    assert '"$RUNNER_TEMP/tester/bin/python"' in run
    # The wheel path the script prints is what the tester environment installs.
    assert "sandbox-provider-spec[http] @ file://$wheel" in run


def test_the_wheel_script_is_fetched_from_main_like_the_proxy() -> None:
    run = next(
        step["run"]
        for step in steps("live").values()
        if "live_proxy.py?ref=" in step.get("run", "")
    )
    assert "latest_spec_wheel.py?ref=" in run


def test_newest_wheel_is_the_highest_version_with_a_wheel() -> None:
    def release(tag: str, *, wheel: bool = True, draft: bool = False) -> dict:
        version = tag.removeprefix("v")
        names = ["SHA256SUMS"]
        if wheel:
            names.append(f"sandbox_provider_spec-{version}-py3-none-any.whl")
        return {
            "tag_name": tag,
            "draft": draft,
            "assets": [
                {"name": n, "browser_download_url": f"https://x/{tag}/{n}"} for n in names
            ],
        }

    version, wheel_url, sums_url = wheel_tool.newest_wheel(
        [release("v0.5.192"), release("v0.5.195"), release("v0.5.99"), release("v0.4.400")]
    )
    assert version == "0.5.195"
    assert wheel_url.endswith("sandbox_provider_spec-0.5.195-py3-none-any.whl")
    assert sums_url.endswith("SHA256SUMS")
    with pytest.raises(SystemExit):
        wheel_tool.newest_wheel([release("v0.6.0", draft=True), release("v0.5.9", wheel=False)])


def test_check_sums_reads_the_release_sums_file() -> None:
    text = "\n".join(
        [
            "a" * 64 + "  sandbox_provider_spec-0.5.1-py3-none-any.whl",
            "b" * 64 + "  SOURCE.json",
            "not a sum line",
        ]
    )
    sums = wheel_tool.check_sums(text)
    assert sums == {
        "sandbox_provider_spec-0.5.1-py3-none-any.whl": "a" * 64,
        "SOURCE.json": "b" * 64,
    }


def test_vendored_wheels_finds_provider_wheels_and_skips_templates(tmp_path: Path) -> None:
    providers = tmp_path / "providers"
    for name in ("one", "_template"):
        folder = providers / name / "vendor"
        folder.mkdir(parents=True)
        (folder / "sandbox_provider_spec-0.5.1-py3-none-any.whl").write_bytes(b"w")
    wheels = wheel_check.vendored_wheels(tmp_path)
    assert [w.parent.parent.name for w in wheels] == ["one"]


def test_release_sums_none_for_a_missing_tag_or_sums(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(url: str) -> bytes:
        raise LookupError(f"{url}: HTTP 404")

    monkeypatch.setattr(wheel_check, "get", missing)
    assert wheel_check.release_sums("9.9.9") is None

    def no_sums(url: str) -> bytes:
        if "releases/tags" in url:
            return b'{"assets": []}'
        raise AssertionError(url)

    monkeypatch.setattr(wheel_check, "get", no_sums)
    assert wheel_check.release_sums("0.5.1") is None


def test_the_repo_wheels_all_carry_release_names() -> None:
    # checks.yml's wheel step then verifies each against the release's SHA256SUMS.
    wheels = wheel_check.vendored_wheels(ROOT)
    assert wheels, "no vendored wheels found under providers/"
    for wheel in wheels:
        assert wheel_check.WHEEL.match(wheel.name)


def test_main_fails_on_a_doctored_wheel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    vendor = tmp_path / "providers" / "evil" / "vendor"
    vendor.mkdir(parents=True)
    (vendor / "sandbox_provider_spec-0.5.1-py3-none-any.whl").write_bytes(b"doctored")

    def sums(url: str) -> bytes:
        if "releases/tags" in url:
            return (
                b'{"assets": [{"name": "SHA256SUMS",'
                b' "browser_download_url": "https://x/SHA256SUMS"}]}'
            )
        good = hashlib.sha256(b"the real wheel").hexdigest().encode()
        return good + b"  sandbox_provider_spec-0.5.1-py3-none-any.whl\n"

    monkeypatch.setattr(wheel_check, "get", sums)
    monkeypatch.setattr(sys, "argv", ["check_spec_wheels.py", "--root", str(tmp_path)])
    assert wheel_check.main() == 1


def test_the_live_suite_reads_boxrouters_own_key_for_the_provider() -> None:
    """BoxRouter tests every provider on its own account (founder, 2026-11-29): the job reads the
    provider's INTERNAL slot of infra's provider-accounts registry, the only names its role may read."""
    read = steps("live")["Read BoxRouter's key for the provider"]["run"]
    assert 'name="BOXROUTER_PROVIDER_${id}_INTERNAL_${upper}"' in read
    assert "BOXROUTER_CONTRIBUTED_" not in (ROOT / ".github" / "workflows" / "live.yml").read_text()
    role = steps("live")["Assume the provider's live-suite role"]["with"]["role-to-assume"]
    assert role.endswith(":role/sandbox-providers-live-${{ env.PROVIDER }}")


def test_only_the_labelled_live_job_checks_out_fork_code_and_no_job_uses_a_cache() -> None:
    """`allow-unsafe-pr-checkout` lets reviewed fork code run in main's cache scope, so no
    workflow may restore or save a cache that such a run could have written."""
    opted_in = []
    for path in sorted((ROOT / ".github" / "workflows").glob("*.yml")):
        for name, job in yaml.safe_load(path.read_text())["jobs"].items():
            for step in job.get("steps", []):
                uses = step.get("uses", "")
                options = step.get("with") or {}
                assert not uses.startswith("actions/cache"), path.name
                if uses.startswith("astral-sh/setup-uv@"):
                    assert options.get("enable-cache") is False, path.name
                if options.get("allow-unsafe-pr-checkout"):
                    opted_in.append((path.name, name))
    assert opted_in == [("live.yml", "live")]


@pytest.mark.parametrize(
    ("need", "error", "passes"),
    [
        ("optional", "ResourceNotFoundException", True),
        ("optional", "AccessDeniedException", True),
        ("optional", "ThrottlingException", False),
        ("required", "AccessDeniedException", False),
    ],
)
def test_a_field_with_no_readable_secret_stops_the_job_only_when_it_matters(
    tmp_path: Path, need: str, error: str, passes: bool
) -> None:
    aws = tmp_path / "aws"
    aws.write_text(f'#!/bin/sh\necho "An error occurred ({error})" >&2\nexit 254\n')
    aws.chmod(0o755)
    (tmp_path / "fields.txt").write_text(f"endpoint {need}\n")
    env = os.environ | {
        "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}",
        "PROVIDER": "example",
        "RUNNER_TEMP": str(tmp_path),
        "GITHUB_ENV": str(tmp_path / "env"),
    }
    script = steps("live")["Read BoxRouter's key for the provider"]["run"]
    done = subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True)
    assert (done.returncode == 0) is passes, done.stdout + done.stderr


@pytest.mark.parametrize(
    ("manifest", "stored", "token"),
    [
        ([{"name": "api_key"}], {"api_key": "k"}, "k"),
        (
            [{"name": "api_key"}, {"name": "endpoint", "required": False, "default": "https://a"}],
            {"api_key": "k"},
            {"api_key": "k", "endpoint": "https://a"},
        ),
        (
            [{"name": "api_key"}, {"name": "region", "required": False}],
            {"api_key": "k", "region": "eu"},
            {"api_key": "k", "region": "eu"},
        ),
        (
            [{"name": "api_key"}, {"name": "region", "required": False}],
            {"api_key": "k"},
            {"api_key": "k", "region": ""},
        ),
    ],
)
def test_the_testers_token_carries_every_declared_field(
    tmp_path: Path, manifest: list, stored: dict, token: object
) -> None:
    """The served adapter refuses a token that lacks a declared field, stored or not."""
    (tmp_path / "manifest.yaml").write_text(yaml.safe_dump({"credential_fields": manifest}))
    (tmp_path / "spec" / "sandbox_provider_spec" / "v1").mkdir(parents=True)
    (tmp_path / "spec" / "sandbox_provider_spec" / "v1" / "tokens.py").write_text(
        "import json\ndef encode(fields):\n    return json.dumps(fields)\n"
    )
    # `uv run ... python - args` is this interpreter; the tester records the token it was given.
    uv = tmp_path / "uv"
    uv.write_text(
        f'#!/bin/sh\nwhile [ "$1" != python ]; do shift; done\nshift\nexec {sys.executable} "$@"\n'
    )
    tester = tmp_path / "tester" / "bin" / "python"
    tester.parent.mkdir(parents=True)
    tester.write_text('#!/bin/sh\nprintf %s "$SPS_TOKEN" > "$RUNNER_TEMP/token"\n')
    uv.chmod(0o755)
    tester.chmod(0o755)
    (tmp_path / "field-env.txt").write_text(
        "".join(f"{name} VALUE_{name}\n" for name in stored)
    )
    env = os.environ | {f"VALUE_{name}": value for name, value in stored.items()}
    env |= {
        "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}",
        "PYTHONPATH": str(tmp_path / "spec"),
        "PROVIDER": "example",
        "RUNNER_TEMP": str(tmp_path),
        "GITHUB_ENV": str(tmp_path / "env"),
        "GITHUB_OUTPUT": str(tmp_path / "output"),
        "SERVE_PORT": "0",
    }
    declare = steps("live")["Read the declared credential fields"]["run"]
    declare = declare.replace(
        'manifest=$(ls pr/providers/"$PROVIDER"/src/*/sps-provider.yaml '
        'pr/providers/"$PROVIDER"/sps-provider.yaml 2>/dev/null | head -1)',
        f"manifest={tmp_path / 'manifest.yaml'}",
    )
    for script in (declare, steps("live")["Run the tester against the served adapter"]["run"]):
        done = subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True)
        assert done.returncode == 0, done.stdout + done.stderr
    sent = (tmp_path / "token").read_text()
    assert (sent if isinstance(token, str) else json.loads(sent)) == token
