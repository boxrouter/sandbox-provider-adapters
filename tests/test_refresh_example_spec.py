"""Tests for scripts/refresh_example_spec.py: release choice, checksum, and the files it writes."""

import hashlib
import importlib.util
import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
_SPEC = importlib.util.spec_from_file_location(
    "refresh_example_spec", ROOT / "scripts" / "refresh_example_spec.py"
)
assert _SPEC and _SPEC.loader
refresh = importlib.util.module_from_spec(_SPEC)
sys.modules["refresh_example_spec"] = refresh
_SPEC.loader.exec_module(refresh)


def release(
    tag: str, *, wheel: bool = True, draft: bool = False, prerelease: bool = False
) -> dict:
    version = tag.removeprefix("v")
    names = ["SHA256SUMS", "SOURCE.json"]
    if wheel:
        names.append(f"sandbox_provider_spec-{version}-py3-none-any.whl")
    return {
        "tag_name": tag,
        "draft": draft,
        "prerelease": prerelease,
        "assets": [
            {"name": n, "browser_download_url": f"https://x/{tag}/{n}"} for n in names
        ],
    }


def test_newest_release_is_the_highest_version_not_the_latest_created() -> None:
    # GitHub lists releases newest-created first; 0.5.192 was created last, 0.5.195 is highest.
    releases = [
        release("v0.5.192"),
        release("v0.5.195"),
        release("v0.5.99"),
        release("v0.4.400"),
    ]
    version, assets = refresh.newest_release(releases)
    assert version == "0.5.195"
    assert assets["SHA256SUMS"] == "https://x/v0.5.195/SHA256SUMS"


def test_newest_release_skips_drafts_prereleases_odd_tags_and_wheelless_releases() -> (
    None
):
    releases = [
        release("v0.6.0", draft=True),
        release("v0.5.300", prerelease=True),
        release("v0.5.250", wheel=False),
        release("sandbox-provider-spec-v0.9.0"),
        release("v0.5.200"),
    ]
    assert refresh.newest_release(releases)[0] == "0.5.200"


def test_no_usable_release_is_an_error() -> None:
    with pytest.raises(refresh.RefreshError, match="no published release"):
        refresh.newest_release([release("v0.1.0", wheel=False)])


def test_wheel_must_match_its_sha256sums_line() -> None:
    wheel = b"wheel bytes"
    name = "sandbox_provider_spec-0.5.195-py3-none-any.whl"
    sums = f"{'0' * 64}  SOURCE.json\n{hashlib.sha256(wheel).hexdigest()}  {name}\n"
    assert refresh.verified_wheel(wheel, sums, name) == wheel
    with pytest.raises(refresh.RefreshError, match="does not match"):
        refresh.verified_wheel(b"tampered", sums, name)
    with pytest.raises(refresh.RefreshError, match="no line"):
        refresh.verified_wheel(wheel, f"{'0' * 64}  SOURCE.json\n", name)


def test_apply_replaces_the_wheel_and_updates_pyproject_and_changelog(
    tmp_path: Path,
) -> None:
    example = tmp_path / "providers" / "example"
    shutil.copytree(
        ROOT / "providers" / "example",
        example,
        ignore=shutil.ignore_patterns(".venv", "__pycache__", "*.whl"),
    )
    before = refresh.vendored_version((example / "pyproject.toml").read_text())
    (
        example / "vendor" / f"sandbox_provider_spec-{before}-py3-none-any.whl"
    ).write_bytes(b"old")
    project_before = refresh.PROJECT_VERSION.search(
        (example / "pyproject.toml").read_text()
    )
    assert project_before

    new_version = refresh.apply(tmp_path, "9.9.9", b"new wheel")

    assert [p.name for p in (example / "vendor").iterdir()] == [
        "sandbox_provider_spec-9.9.9-py3-none-any.whl"
    ]
    pyproject = (example / "pyproject.toml").read_text()
    assert refresh.vendored_version(pyproject) == "9.9.9"
    assert new_version == refresh.bump_patch(project_before.group("version"))
    assert f'version = "{new_version}"' in pyproject
    changelog = (example / "CHANGELOG.md").read_text()
    assert changelog.startswith(
        f"# Changelog\n\n## {new_version}\n\n- Vendor the SPS 9.9.9 wheel"
    )
    assert f"replacing {before}" in changelog


def test_the_example_vendors_exactly_one_wheel_and_points_at_it() -> None:
    example = ROOT / "providers" / "example"
    version = refresh.vendored_version((example / "pyproject.toml").read_text())
    assert [p.name for p in (example / "vendor").glob("*.whl")] == [
        f"sandbox_provider_spec-{version}-py3-none-any.whl"
    ]
