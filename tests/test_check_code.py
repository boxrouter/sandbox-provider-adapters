"""Tests for scripts/check_code.py: one fixture per rule, and the ways round a rule it refuses."""

import importlib.util
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from conftest import Repo

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "code-checks"
SOURCE = "src/sps_provider_fx"
PREFIX = "fx: src/sps_provider_fx/__init__.py"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


_load("check_provider")  # check_code imports it
checker = _load("check_code")


def check(folder: Path) -> list[str]:
    failures, _ = checker.check_folder(folder, "fx", {"websockets"}, Path("."))
    return failures


def adapter(tmp_path: Path, source: str, **modules: str) -> Path:
    """A provider folder `fx` with `source` as its package and `modules` beside it."""
    shutil.copytree(FIXTURES / "clean", tmp_path / "fx")
    (tmp_path / "fx" / SOURCE / "__init__.py").write_text(source)
    for name, text in modules.items():
        (tmp_path / "fx" / SOURCE / f"{name}.py").write_text(text)
    return tmp_path / "fx"


def rules(failures: list[str]) -> set[str]:
    return {line.split(": ")[2] for line in failures}


@pytest.mark.parametrize(
    ("case", "failures"),
    [
        ("reads-env", ["3: import: os is not allowed", "7: import: reaches environ"]),
        ("calls-builtin", ["4: builtin: eval"]),
        (
            "introspection",
            [
                "4: introspection: attribute __class__",
                "4: introspection: attribute __subclasses__",
            ],
        ),
        ("no-transport", ["7: network: httpx.AsyncClient without transport=<a plain name>"]),
        ("spawns-process", ["7: process: attribute create_subprocess_exec"]),
        ("import-time", ["5: import_time: httpx.AsyncClient(...) is called at import"]),
        ("unlisted-host", ["3: host: 'evil.test' is not in api_domains"]),
        ("cloud-module", ["3: import: boxrouter_core is not allowed"]),
        ("clean", []),
    ],
)
def test_fixture(case: str, failures: list[str]) -> None:
    assert check(FIXTURES / case) == [f"{PREFIX}:{line}" for line in failures]


@pytest.mark.parametrize(
    ("case", "failure"),
    [
        ("build-hook", "pyproject.toml:1: build: tool.hatch.build.hooks is not allowed"),
        ("entry-point-group", "pyproject.toml:1: build: entry-point group pytest11 is not allowed"),
        ("pth-file", "fx.pth:1: build: a .pth file runs code when Python starts"),
    ],
)
def test_build_fixture(case: str, failure: str) -> None:
    assert check(FIXTURES / case) == [f"fx: {failure}"]


WHEEL = 'packages = ["src/sps_provider_fx"]'
ENTRY = 'fx = "sps_provider_fx:FxProvider"'


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('"hatchling==1.32.4"', '"hatchling"'),
        ('"hatchling==1.32.4"', '"hatchling==1.32.4", "evil"'),
        ('"hatchling.build"', '"hatchling.build"\nbackend-path = ["."]'),
        (WHEEL, 'packages = ["src/sps_provider_fx", "src/other"]'),
        (WHEEL, f'{WHEEL}\n[tool.hatch.build.targets.wheel.force-include]\n"a" = "b"'),
        (WHEEL, f"{WHEEL}\n[tool.hatch.build.targets.wheel.shared-data]\n"),
        (WHEEL, f"{WHEEL}\n[tool.hatch.build.targets.wheel.hooks.custom]\n"),
        (WHEEL, f"{WHEEL}\n[tool.hatch.build.targets.sdist]\n"),
        (WHEEL, f"{WHEEL}\n[tool.hatch.metadata.hooks.custom]\n"),
        (WHEEL, f'{WHEEL}\n[tool.hatch.version]\nsource = "code"\npath = "v.py"'),
        (f"[tool.hatch.build.targets.wheel]\n{WHEEL}", ""),
        (ENTRY, 'fx = "os:system"'),
        (ENTRY, 'other = "sps_provider_fx:FxProvider"'),
        (ENTRY, f'{ENTRY}\ntwo = "sps_provider_fx:FxProvider"'),
        ('version = "0.1.0"', 'version = "0.1.0"\nscripts = {x = "sps_provider_fx:x"}'),
        ('version = "0.1.0"', 'version = "0.1.0"\ngui-scripts = {x = "sps_provider_fx:x"}'),
        ('version = "0.1.0"', 'dynamic = ["version"]'),
        ('version = "0.1.0"', 'version = "0.1.0"\nreadme = "/proc/self/environ"'),
        (WHEEL, f'{WHEEL}\n[tool.uv.sources]\nhatchling = {{path = "fake"}}'),
        (WHEEL, f'{WHEEL}\n[tool.uv.sources]\nsandbox-provider-spec = {{path = "fake"}}'),
        (WHEEL, f'{WHEEL}\n[tool.uv.extra-build-dependencies]\nsps-provider-fx = ["evil"]'),
        (WHEEL, f'{WHEEL}\n[[tool.uv.index]]\nurl = "https://api.fx.test"'),
        ("[build-system]", "[build-system"),
    ],
)
def test_pyproject_that_would_build_or_start_something_else(
    tmp_path: Path, old: str, new: str
) -> None:
    folder = adapter(tmp_path, "")
    manifest = folder / "pyproject.toml"
    text = manifest.read_text()
    assert old in text
    manifest.write_text(text.replace(old, new))
    assert rules(check(folder)) == {"build"}


def test_the_vendored_spec_wheel_is_an_allowed_source(tmp_path: Path) -> None:
    folder = adapter(tmp_path, "")
    with (folder / "pyproject.toml").open("a") as manifest:
        manifest.write(
            "\n[tool.uv.sources]\nsandbox-provider-spec = "
            '{path = "vendor/sandbox_provider_spec-0.5.86-py3-none-any.whl"}\n'
        )
    assert check(folder) == []


@pytest.mark.parametrize(
    "name",
    [
        "hatch_build.py",
        "tools/setup.py",
        "hatch.toml",
        "uv.toml",
        ".python-version",
        "tests/deep/x.PTH",
    ],
)
def test_file_a_build_or_a_start_would_run(tmp_path: Path, name: str) -> None:
    folder = adapter(tmp_path, "")
    (folder / name).parent.mkdir(parents=True, exist_ok=True)
    (folder / name).write_text("")
    assert [line.split(": ")[1:3] for line in check(folder)] == [[f"{name}:1", "build"]]


def test_symbolic_link_in_the_folder(tmp_path: Path) -> None:
    folder = adapter(tmp_path, "")
    (folder / "README.md").symlink_to("/proc/self/environ")
    assert check(folder) == ["fx: README.md:1: build: a symbolic link in the provider folder"]


def test_local_environment_counts_only_when_git_tracks_it(repo: Repo) -> None:
    folder = repo.root / "providers/fx"
    shutil.copytree(FIXTURES / "clean", folder)
    repo.write("providers/fx/.venv/lib/site.pth", "")
    assert check(folder) == []
    repo.git("add", "-f", "providers/fx/.venv/lib/site.pth")
    assert check(folder) == [
        "fx: .venv/lib/site.pth:1: build: a .pth file runs code when Python starts"
    ]


def body(imports: str, line: str) -> str:
    return f"{imports}\n\nasync def f(x, t):\n    {line}\n"


@pytest.mark.parametrize(
    ("rule", "source"),
    [
        # A module that an allowed module holds.
        ("import", body("import uuid", "return uuid.os.environ")),
        ("import", "from uuid import os\n"),
        ("import", body("import asyncio", "return asyncio.events")),
        ("import", body("import urllib.parse", "return urllib.request.urlopen(x)")),
        ("import", body("import uuid", "alias = uuid\n    return alias")),
        ("import", "from asyncio import *\n"),
        ("import", "from asyncio.log import logger\n"),
        ("import", body("import websockets.asyncio.client", "return websockets.asyncio.client.os")),
        ("import", "from websockets.asyncio.client import urllib\n"),
        ("import", "from httpx._client import Client\n"),
        # Files and the environment through an allowed module.
        ("import", body("import io", "return io.open(x)")),
        ("import", body("import codecs", "return codecs.open(x)")),
        ("import", body("import posixpath", "return posixpath.expandvars(x)")),
        # The standard's client, server and loaders.
        ("import", "from sandbox_provider_spec.v1 import HttpProvider\n"),
        ("import", "from sandbox_provider_spec.v1 import serve\n"),
        ("import", "from sandbox_provider_spec.v1 import http_client\n"),
        ("import", "from sandbox_provider_spec.v1 import installed\n"),
        ("import", "import sandbox_provider_spec.v1.tester\n"),
        ("import", "import sps_provider_other\n"),
        ("import", "from .. import x\n"),
        # Attribute access that is not written as one.
        (
            "introspection",
            body("", "match x:\n        case object(__class__=k):\n            return k"),
        ),
        ("introspection", body("", "return '{0.__globals__}'.format(x)")),
        ("introspection", body("import operator", "return operator.attrgetter(t)(x)")),
        ("introspection", body("import typing", "return typing.get_type_hints(x)")),
        ("introspection", body("import functools", "return functools.wraps(x, assigned=t)(t)")),
        ("introspection", body("", "return x.cr_frame")),
        # Requests that skip the transport.
        ("network", body("import httpx", "return await httpx.get(x)")),
        ("network", body("import httpx as h", "return h.Client()")),
        ("network", "from httpx import AsyncHTTPTransport\n"),
        ("network", body("import httpx", "return httpx.AsyncClient(transport=None)")),
        ("network", body("import httpx", "return httpx.AsyncClient(transport=t, proxy=x)")),
        ("network", body("import httpx", "return httpx.AsyncClient(transport=t, mounts=x)")),
        ("network", body("import httpx", "return httpx.AsyncClient(transport=t, **x)")),
        ("network", body("import httpx", "make = httpx.AsyncClient\n    return make()")),
        ("network", "import httpx\n\nclass Own(httpx.AsyncClient):\n    pass\n"),
        ("network", body("from httpx import AsyncClient as C", "return C()")),
        ("network", "from asyncio import open_connection\n"),
        ("network", "from websockets.asyncio.server import serve\n"),
        # The process that every request shares.
        ("process", body("import time", "time.sleep(1)")),
        ("process", "from time import sleep\n"),
        ("process", body("", "raise SystemExit(1)")),
        ("process", body("import asyncio", "await asyncio.to_thread(x)")),
        ("process", body("import asyncio", "asyncio.sleep = x")),
        ("process", body("import httpx", "httpx.codes[x] = t")),
        ("builtin", "def f(x):\n    return \uff45val(x)\n"),
        # Work at import.
        ("import_time", "def f():\n    pass\n\nf.x = 1\nfor i in range(2):\n    pass\n"),
        ("import_time", "import asyncio\n\n@asyncio.run\nasync def f():\n    pass\n"),
        ("import_time", "import asyncio\n\ndef f(a=asyncio.new_event_loop()):\n    pass\n"),
        ("import_time", "import asyncio\n\nclass C:\n    loop = asyncio.new_event_loop()\n"),
        ("import_time", "import asyncio\n\nlist = asyncio.run\nx = list(1)\n"),
        ("import_time", "x = 'a b'.split()\n"),
        # Hosts.
        ("host", "URL = 'https://api.fx.test@evil.test/x'\n"),
        ("host", "URL = 'WSS://evil.test'\n"),
        ("host", "def f(p):\n    return f'https://evil.test/{p}'\n"),
        ("host", "def f():\n    return f\"{'https://evil.test'}\"\n"),
        ("host", "def ProviderInfo(*a):\n    return ProviderInfo(1, 2, 'https://evil.test')\n"),
    ],
)
def test_way_round_a_rule(tmp_path: Path, rule: str, source: str) -> None:
    assert rule in rules(check(adapter(tmp_path, source)))


@pytest.mark.parametrize(
    "source",
    [
        "from sandbox_provider_spec.v1 import ProviderInfo\n\ndef f(a):\n"
        "    return ProviderInfo(a, a, 'https://docs.other.test')\n",
        "def f(a):\n    return f'https://{a}.fx.test', a.replace('https://', 'wss://')\n",
        "import urllib.parse\nfrom email import utils\n\ndef f(a):\n"
        "    return urllib.parse.quote(a), utils.parsedate_to_datetime(a)\n",
        "import websockets.asyncio.client\nimport websockets.exceptions\n\nasync def f(a):\n"
        "    try:\n        return await websockets.asyncio.client.connect(a)\n"
        "    except websockets.exceptions.ConnectionClosed:\n        raise\n",
        "from dataclasses import dataclass, field\n\n@dataclass(frozen=True)\nclass C:\n"
        "    a: list = field(default_factory=list)\n\n    @property\n    def b(self):\n"
        "        return 1\n\nONE = C()\n",
    ],
)
def test_allowed_code(tmp_path: Path, source: str) -> None:
    assert check(adapter(tmp_path, source)) == []


def test_suffix_domain_covers_the_bare_name_and_its_hosts(tmp_path: Path) -> None:
    folder = adapter(
        tmp_path,
        "A = 'https://wild.test'\nB = 'https://a.wild.test:443/x'\nC = 'https://notwild.test'\n",
    )
    (folder / SOURCE / "sps-provider.yaml").write_text("api_domains: [.wild.test]\n")
    assert check(folder) == [f"{PREFIX}:3: host: 'notwild.test' is not in api_domains"]


def test_a_name_the_package_re_exports_is_followed(tmp_path: Path) -> None:
    folder = adapter(
        tmp_path,
        "from sps_provider_fx.other import Client\n\ndef f():\n    return Client()\n",
        other="from httpx import AsyncClient as Client\n",
    )
    assert rules(check(folder)) == {"network"}


def test_only_source_of_the_package_may_be_under_src(tmp_path: Path) -> None:
    folder = adapter(tmp_path, "")
    (folder / SOURCE / "native.so").write_bytes(b"")
    (folder / SOURCE / "linked.py").symlink_to(folder / SOURCE / "__init__.py")
    (folder / "src/helper.py").write_text("")
    cache = folder / SOURCE / "__pycache__"
    cache.mkdir()
    (cache / "left_by_a_test_run.pyc").write_bytes(b"")
    assert check(folder) == [
        "fx: src/helper.py:1: import: source outside the package sps_provider_fx",
        "fx: src/sps_provider_fx/linked.py:1: build: a symbolic link in the provider folder",
        "fx: src/sps_provider_fx/linked.py:1: import: a symbolic link under src",
        "fx: src/sps_provider_fx/native.so:1: import: an importable file that is not source",
    ]


def cli(*args: str, root: Path = ROOT) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "check_code.py"), *args],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )


def test_cli_on_a_folder_path() -> None:
    passed = cli("--path", "tests/fixtures/code-checks/clean")
    assert (passed.returncode, passed.stdout) == (0, "fx: code checks passed (1 files)\n")
    failed = cli("--path", "tests/fixtures/code-checks/unlisted-host")
    assert (failed.returncode, failed.stderr) == (
        1,
        "fx: tests/fixtures/code-checks/unlisted-host/src/sps_provider_fx/__init__.py:3: "
        "host: 'evil.test' is not in api_domains\n",
    )


def test_cli_changed_folders_skips_the_ones_published_from_boxrouter(repo: Repo) -> None:
    repo.write("policy/cloud-owned-providers.txt", "theirs\n")
    repo.git("add", "-A")
    repo.git("commit", "-q", "-m", "owned")
    repo.git("switch", "-q", "-c", "pr")
    shutil.copytree(FIXTURES / "unlisted-host", repo.root / "providers/fx")
    repo.write("providers/theirs/src/sps_provider_theirs/__init__.py", "import os\n")
    repo.git("add", "-A")
    repo.git("commit", "-q", "-m", "change")
    done = cli("--changed", "--base", "main", "--root", str(repo.root))
    assert (done.returncode, done.stdout, done.stderr) == (
        1,
        "theirs: skipped (published from BoxRouter's own source)\n",
        "fx: providers/fx/src/sps_provider_fx/__init__.py:3: "
        "host: 'evil.test' is not in api_domains\n",
    )


@pytest.mark.parametrize("provider", ["example", "runcloud"])
def test_the_repository_adapters_pass(provider: str) -> None:
    done = cli(provider)
    assert (done.returncode, done.stderr) == (0, "")
