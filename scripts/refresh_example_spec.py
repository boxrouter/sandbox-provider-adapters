"""Vendor the newest public SPS release into `providers/example/`.

`providers/example/` is the template that every new provider copies, so its `vendor/` wheel is
the SPS release a new adapter starts on. This script keeps it current:

    python3 scripts/refresh_example_spec.py           # refresh if a newer release exists
    python3 scripts/refresh_example_spec.py --check   # exit 1 and say so when one exists

It picks the highest `vX.Y.Z` release of the spec repository by version number (not GitHub's
"Latest" mark, which follows creation order), downloads its wheel, checks the wheel against the
release's `SHA256SUMS`, replaces the vendored wheel, points `pyproject.toml` at it, raises the
example's patch version, adds a `CHANGELOG.md` entry and runs `uv lock`. It changes nothing when
the example already vendors the newest release. It reads only public release data; a `GH_TOKEN`
in the environment is used for the API call when set, to avoid the anonymous rate limit.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import urllib.request
from pathlib import Path

SPEC_REPOSITORY = "boxrouter/sandbox-provider-spec"
EXAMPLE = Path("providers/example")
TAG = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")
WHEEL = "sandbox_provider_spec-{version}-py3-none-any.whl"
SOURCE_LINE = re.compile(
    r'^sandbox-provider-spec = \{ path = "vendor/sandbox_provider_spec-'
    r'(?P<version>\d+\.\d+\.\d+)-py3-none-any\.whl" \}$',
    re.MULTILINE,
)
PROJECT_VERSION = re.compile(r'^version = "(?P<version>\d+\.\d+\.\d+)"$', re.MULTILINE)


class RefreshError(Exception):
    """A refresh that cannot proceed; the message says why."""


def _get(url: str) -> bytes:
    request = urllib.request.Request(
        url, headers={"Accept": "application/vnd.github+json"}
    )
    token = os.environ.get("GH_TOKEN")
    if token and url.startswith("https://api.github.com/"):
        request.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(request, timeout=60) as response:
        return response.read()


def newest_release(releases: list[dict]) -> tuple[str, dict[str, str]]:
    """Return the highest published `vX.Y.Z` release with a wheel: (version, asset name -> URL)."""
    best: tuple[tuple[int, int, int], str, dict[str, str]] | None = None
    for release in releases:
        match = TAG.match(release.get("tag_name", ""))
        if not match or release.get("draft") or release.get("prerelease"):
            continue
        version = ".".join(match.groups())
        assets = {
            a["name"]: a["browser_download_url"] for a in release.get("assets", [])
        }
        if WHEEL.format(version=version) not in assets or "SHA256SUMS" not in assets:
            continue
        key = tuple(int(part) for part in match.groups())
        if best is None or key > best[0]:
            best = (key, version, assets)  # type: ignore[assignment]
    if best is None:
        raise RefreshError(f"{SPEC_REPOSITORY} has no published release with a wheel")
    return best[1], best[2]


def list_releases() -> list[dict]:
    """Read the spec repository's recent releases (the newest 100 by creation)."""
    url = f"https://api.github.com/repos/{SPEC_REPOSITORY}/releases?per_page=100"
    return json.loads(_get(url))


def vendored_version(pyproject: str) -> str:
    match = SOURCE_LINE.search(pyproject)
    if not match:
        raise RefreshError(
            f"{EXAMPLE}/pyproject.toml has no vendored sandbox-provider-spec source"
        )
    return match.group("version")


def verified_wheel(wheel: bytes, sums: str, name: str) -> bytes:
    """Return the wheel when its SHA-256 matches its `SHA256SUMS` line, else raise."""
    for line in sums.splitlines():
        digest, _, listed = line.strip().partition("  ")
        if listed.lstrip("*") == name:
            if hashlib.sha256(wheel).hexdigest() != digest:
                raise RefreshError(
                    f"{name}: SHA-256 does not match the release's SHA256SUMS"
                )
            return wheel
    raise RefreshError(f"{name}: the release's SHA256SUMS has no line for it")


def bump_patch(version: str) -> str:
    major, minor, patch = (int(part) for part in version.split("."))
    return f"{major}.{minor}.{patch + 1}"


def apply(root: Path, version: str, wheel: bytes) -> str:
    """Write the new wheel, pyproject and changelog; return the example's new version."""
    example = root / EXAMPLE
    pyproject_path = example / "pyproject.toml"
    pyproject = pyproject_path.read_text()
    current = vendored_version(pyproject)
    name = WHEEL.format(version=version)
    for old in (example / "vendor").glob("sandbox_provider_spec-*.whl"):
        old.unlink()
    (example / "vendor" / name).write_bytes(wheel)
    pyproject = SOURCE_LINE.sub(
        f'sandbox-provider-spec = {{ path = "vendor/{name}" }}', pyproject, count=1
    )
    project = PROJECT_VERSION.search(pyproject)
    if not project:
        raise RefreshError(f"{EXAMPLE}/pyproject.toml has no project version")
    new_version = bump_patch(project.group("version"))
    pyproject = PROJECT_VERSION.sub(f'version = "{new_version}"', pyproject, count=1)
    pyproject_path.write_text(pyproject)
    changelog_path = example / "CHANGELOG.md"
    changelog = changelog_path.read_text()
    heading = "# Changelog\n\n"
    if not changelog.startswith(heading):
        raise RefreshError(f"{EXAMPLE}/CHANGELOG.md does not start with '# Changelog'")
    entry = (
        f"## {new_version}\n\n"
        f"- Vendor the SPS {version} wheel (the newest release, replacing {current}; its SHA-256 "
        "matches the release's `SHA256SUMS`); `uv.lock` follows. Written by "
        "`scripts/refresh_example_spec.py`.\n\n"
    )
    changelog_path.write_text(heading + entry + changelog[len(heading) :])
    return new_version


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--check", action="store_true", help="only report; exit 1 when behind"
    )
    parser.add_argument("--root", type=Path, default=Path("."), help="repository root")
    args = parser.parse_args(argv)
    try:
        current = vendored_version((args.root / EXAMPLE / "pyproject.toml").read_text())
        version, assets = newest_release(list_releases())
        newest = tuple(int(part) for part in version.split("."))
        if tuple(int(part) for part in current.split(".")) >= newest:
            print(f"{EXAMPLE} vendors SPS {current}, the newest release")
            return 0
        if args.check:
            print(f"{EXAMPLE} vendors SPS {current}; the newest release is {version}")
            return 1
        name = WHEEL.format(version=version)
        wheel = verified_wheel(
            _get(assets[name]), _get(assets["SHA256SUMS"]).decode(), name
        )
        new_version = apply(args.root, version, wheel)
        subprocess.run(
            ["uv", "lock", "--project", str(args.root / EXAMPLE)], check=True
        )
    except RefreshError as error:
        print(f"refresh_example_spec: {error}", file=sys.stderr)
        return 2
    print(f"{EXAMPLE} {new_version}: SPS {current} -> {version}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
