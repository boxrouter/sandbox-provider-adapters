"""Tests for scripts/release.py: reproducible builds, a lock that matches its files, next-tag."""

import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "release.py"
IGNORE = shutil.ignore_patterns(".venv", "__pycache__", ".pytest_cache", ".ruff_cache")


def release(*args: str, root: Path = ROOT) -> str:
    done = subprocess.run(
        [sys.executable, str(SCRIPT), "--root", str(root), *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return done.stdout


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def tree(directory: Path) -> dict[str, bytes]:
    return {p.name: p.read_bytes() for p in sorted(directory.iterdir())}


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("release") / "out"
    release("build", "--out", str(out))
    return out


def test_two_builds_of_one_commit_are_identical(built: Path, tmp_path: Path) -> None:
    second = tmp_path / "second"
    release("build", "--out", str(second))
    assert tree(built) == tree(second)


def test_lock_lines_match_the_files(built: Path) -> None:
    lines = (built / "providers.lock").read_text().splitlines()
    declarations = json.loads((built / "declarations.json").read_text())
    providers = declarations["providers"]
    assert declarations["schema"] == 1
    assert len(lines) == len(providers) + 1
    for line, provider in zip(lines, sorted(providers), strict=False):
        name, version, wheel, wheel_hash, requirements_hash = line.split(" ")
        assert name == provider
        assert version == providers[provider]["version"]
        assert wheel_hash == sha256(built / wheel)
        assert requirements_hash == sha256(built / f"requirements-{provider}.txt")
        requirements = (built / f"requirements-{provider}.txt").read_text()
        assert "sandbox-provider-spec" not in requirements
        assert "vendor" not in requirements
        assert "--hash=sha256:" in requirements
    assert lines[-1] == f"declarations.json {sha256(built / 'declarations.json')}"


def git_repo(root: Path, tags: list[str]) -> Path:
    def git(*args: str) -> None:
        subprocess.run(
            ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.test", *args],
            check=True,
            capture_output=True,
        )

    root.mkdir()
    git("init", "-q", "-b", "main")
    git("commit", "-q", "--allow-empty", "-m", "base")
    for tag in tags:
        git("tag", tag)
    return root


def test_next_tag_without_tags_is_v0_1_0(tmp_path: Path) -> None:
    root = git_repo(tmp_path / "repo", ["not-a-release"])
    assert release("next-tag", root=root).strip() == "v0.1.0"


def test_next_tag_raises_the_patch_of_the_newest_tag(tmp_path: Path) -> None:
    root = git_repo(tmp_path / "repo", ["v0.2.9", "v0.10.3", "v0.9.12", "other"])
    assert release("next-tag", root=root).strip() == "v0.10.4"


ENDPOINT_YAML = (
    "provider_id: pingo\nname: Pingo\nspec_version: '1.0'\nbase_url: https://api.pingo.test/box\n"
)
PINGO_DECLARATION = {
    "credential_fields": [
        {"description": "API key for Pingo", "name": "api_key", "secret": True}
    ],
    "endpoint": {"base_url": "https://api.pingo.test/box"},
    "name": "Pingo",
    "provider_id": "pingo",
    "spec_version": "1.0",
}


def endpoint_folder(root: Path) -> None:
    folder = root / "providers" / "pingo"
    (folder / "brand").mkdir(parents=True)
    (folder / "endpoint.yaml").write_text(ENDPOINT_YAML)
    (folder / "OWNERS").write_text("@pingo-dev\n")
    (folder / "brand" / "mark.svg").write_text("<svg/>\n")


def template_adapter(root: Path) -> Path:
    """The template adapter and the policy that the release checks it against."""
    shutil.copytree(ROOT / "policy", root / "policy", dirs_exist_ok=True)
    folder = root / "providers" / "example"
    shutil.copytree(ROOT / "providers" / "example", folder, ignore=IGNORE)
    return folder


def test_an_endpoint_folder_is_declared_and_builds_no_package(tmp_path: Path) -> None:
    root = git_repo(tmp_path / "repo", [])
    endpoint_folder(root)
    out = tmp_path / "out"
    release("build", "--out", str(out), root=root)
    declarations = json.loads((out / "declarations.json").read_text())
    assert declarations == {"schema": 1, "providers": {"pingo": PINGO_DECLARATION}}
    assert sorted(p.name for p in out.iterdir()) == ["declarations.json", "providers.lock"]
    assert (out / "providers.lock").read_text() == (
        f"declarations.json {sha256(out / 'declarations.json')}\n"
    )


def test_an_endpoint_folder_beside_an_adapter_adds_only_its_declaration(
    built: Path, tmp_path: Path
) -> None:
    root = git_repo(tmp_path / "repo", [])
    template_adapter(root)
    endpoint_folder(root)
    out = tmp_path / "out"
    release("build", "--out", str(out), root=root)
    declarations = json.loads((out / "declarations.json").read_text())
    assert sorted(declarations["providers"]) == ["example", "pingo"]
    assert declarations["providers"]["pingo"] == PINGO_DECLARATION
    lines = (out / "providers.lock").read_text().splitlines()
    assert [line.split(" ")[0] for line in lines] == ["example", "declarations.json"]
    assert [p.name for p in out.glob("*.whl")] == [
        p.name for p in built.glob("sps_provider_example-*.whl")
    ]


def test_an_endpoint_folder_with_another_provider_id_fails_the_build(tmp_path: Path) -> None:
    root = git_repo(tmp_path / "repo", [])
    endpoint_folder(root)
    (root / "providers" / "pingo" / "endpoint.yaml").write_text(
        ENDPOINT_YAML.replace("provider_id: pingo", "provider_id: other")
    )
    done = subprocess.run(
        [sys.executable, str(SCRIPT), "--root", str(root), "build", "--out", str(tmp_path / "out")],
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 1
    assert "pingo: endpoint.yaml provider_id is 'other'" in done.stderr


def failed_build(root: Path, out: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), "--root", str(root), "build", "--out", str(out)],
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize(
    ("case", "line"),
    [
        (
            "build-hook",
            "providers/fx/pyproject.toml:1: build: tool.hatch.build.hooks is not allowed",
        ),
        (
            "unlisted-host",
            "providers/fx/src/sps_provider_fx/__init__.py:3: "
            "host: 'evil.test' is not in api_domains",
        ),
    ],
)
def test_a_provider_that_fails_the_code_checks_stops_the_release(
    tmp_path: Path, case: str, line: str
) -> None:
    root = git_repo(tmp_path / "repo", [])
    template_adapter(root)  # sorts before `fx`, and must not be built either
    shutil.copytree(ROOT / "tests" / "fixtures" / "code-checks" / case, root / "providers" / "fx")
    out = tmp_path / "out"
    done = failed_build(root, out)
    assert (done.returncode, done.stderr) == (1, f"fx: {line}\n")
    assert not out.exists()


def test_every_failing_provider_is_reported(tmp_path: Path) -> None:
    root = git_repo(tmp_path / "repo", [])
    source = template_adapter(root) / "src" / "sps_provider_example" / "facts.py"
    source.write_text(source.read_text() + "import os\n")
    shutil.copytree(
        ROOT / "tests" / "fixtures" / "code-checks" / "pth-file", root / "providers" / "fx"
    )
    done = failed_build(root, tmp_path / "out")
    assert done.returncode == 1
    assert [line.split(": ")[0] for line in done.stderr.splitlines()] == ["example", "fx"]


def test_a_folder_published_from_boxrouter_is_built_without_the_code_checks(
    tmp_path: Path,
) -> None:
    root = git_repo(tmp_path / "repo", [])
    source = template_adapter(root) / "src" / "sps_provider_example" / "facts.py"
    source.write_text(source.read_text() + "import os\n")
    (root / "policy" / "cloud-owned-providers.txt").write_text("example\n")
    out = tmp_path / "out"
    release("build", "--out", str(out), root=root)
    assert len(list(out.glob("sps_provider_example-*.whl"))) == 1


HYPHENATED = "zzsynthetic-adapter"


def hyphenated_adapter(root: Path) -> Path:
    """The template adapter copied as CONTRIBUTING.md says, under a hyphenated id."""
    folder = root / "providers" / HYPHENATED
    template_adapter(root).rename(folder)
    (root / "policy" / "allowed-dependencies.yaml").write_text(
        f"global: [sandbox-provider-spec, httpx]\nproviders:\n  {HYPHENATED}: [websockets]\n"
    )
    module = "sps_provider_zzsynthetic_adapter"
    package = folder / "src" / module
    (folder / "src" / "sps_provider_example").rename(package)
    renamed = [folder / "pyproject.toml", folder / "uv.lock", package / "sps-provider.yaml"]
    for path in [*renamed, *package.glob("*.py")]:
        text = path.read_text()
        text = text.replace("from sps_provider_example.", f"from {module}.")
        text = text.replace("provider_id: example", f"provider_id: {HYPHENATED}")
        text = text.replace("sps-provider-example", f"sps-provider-{HYPHENATED}")
        text = text.replace('example = "sps_provider_example:', f'{HYPHENATED} = "{module}:')
        text = text.replace("src/sps_provider_example", f"src/{module}")
        text = text.replace('license = "Apache-2.0"', 'license = "LicenseRef-PolyForm-Shield-1.0.0"')
        path.write_text(text)
    (folder / "LICENSE").unlink()
    return folder


def test_a_hyphenated_adapter_builds_and_is_declared_by_its_id(tmp_path: Path) -> None:
    root = git_repo(tmp_path / "repo", [])
    hyphenated_adapter(root)
    out = tmp_path / "out"
    release("build", "--out", str(out), root=root)
    declarations = json.loads((out / "declarations.json").read_text())
    assert list(declarations["providers"]) == [HYPHENATED]
    assert declarations["providers"][HYPHENATED]["provider_id"] == HYPHENATED
    lock = (out / "providers.lock").read_text().splitlines()
    assert lock[0].split(" ")[0] == HYPHENATED
    assert (out / f"requirements-{HYPHENATED}.txt").is_file()


@pytest.mark.parametrize("folder", ["Upper", "under_score", "a", "x" * 33])
def test_a_folder_outside_the_sps_rule_fails_the_build(tmp_path: Path, folder: str) -> None:
    root = git_repo(tmp_path / "repo", [])
    endpoint_folder(root)
    (root / "providers" / "pingo").rename(root / "providers" / folder)
    (root / "providers" / folder / "endpoint.yaml").write_text(
        ENDPOINT_YAML.replace("provider_id: pingo", f"provider_id: {folder}")
    )
    done = subprocess.run(
        [sys.executable, str(SCRIPT), "--root", str(root), "build", "--out", str(tmp_path / "out")],
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 1
    assert f"{folder}: the folder name does not match" in done.stderr
