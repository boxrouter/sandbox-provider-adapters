"""Check that every vendored `sandbox_provider_spec` wheel is a published SPS release.

For each `providers/<id>/vendor/sandbox_provider_spec-<v>-py3-none-any.whl` the wheel's
sha256 must be the digest the spec repository's release `v<v>` lists in its `SHA256SUMS`
asset. The live suite serves the adapter through this wheel and checks it never through the
pull request's own files, so a folder cannot substitute a modified spec.

    python3 scripts/check_spec_wheels.py [--root DIR]

Prints one line per failure on stderr and exits 1; prints a summary and exits 0 when every
vendored wheel verifies. It reads only public release data; a `GH_TOKEN` in the environment
is used for the API call when set, to avoid the anonymous rate limit.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import urllib.request
from pathlib import Path

SPEC_REPOSITORY = "boxrouter/sandbox-provider-spec"
WHEEL = re.compile(r"^sandbox_provider_spec-(?P<version>\d+\.\d+\.\d+)-py3-none-any\.whl$")


def get(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"Accept": "application/vnd.github+json"})
    token = os.environ.get("GH_TOKEN")
    if token and url.startswith("https://api.github.com/"):
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.read()
    except urllib.error.HTTPError as error:
        raise LookupError(f"{url}: HTTP {error.code}") from error


def release_sums(version: str) -> dict[str, str] | None:
    """The release `v<version>`'s SHA256SUMS as {asset name: hex digest}, or None."""
    try:
        release = json.loads(
            get(f"https://api.github.com/repos/{SPEC_REPOSITORY}/releases/tags/v{version}")
        )
    except LookupError:
        return None
    sums_url = next(
        (a["browser_download_url"] for a in release.get("assets", []) if a["name"] == "SHA256SUMS"),
        None,
    )
    if sums_url is None:
        return None
    sums = {}
    for line in get(sums_url).decode("utf-8").splitlines():
        parts = line.split()
        if len(parts) == 2 and re.fullmatch(r"[0-9a-f]{64}", parts[0]):
            sums[parts[1]] = parts[0]
    return sums


def vendored_wheels(root: Path) -> list[Path]:
    providers = root / "providers"
    if not providers.is_dir():
        return []
    wheels = []
    for folder in sorted(providers.iterdir()):
        if folder.is_dir() and not folder.name.startswith("_"):
            wheels += sorted((folder / "vendor").glob("sandbox_provider_spec-*-py3-none-any.whl"))
    return wheels


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."), help="repository root")
    args = parser.parse_args()
    wheels = vendored_wheels(args.root)
    failures = []
    sums_by_version: dict[str, dict[str, str] | None] = {}
    for wheel in wheels:
        match = WHEEL.match(wheel.name)
        provider = wheel.parent.parent.name
        if not match:
            failures.append(f"{provider}: vendored wheel name is not a release wheel: {wheel.name}")
            continue
        version = match["version"]
        if version not in sums_by_version:
            try:
                sums_by_version[version] = release_sums(version)
            except LookupError as error:
                sys.exit(f"cannot check the vendored wheels: {error}")
        sums = sums_by_version[version]
        digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
        if sums is None:
            failures.append(
                f"{provider}: v{version} is not a release of the spec repository with SHA256SUMS"
            )
        elif sums.get(wheel.name) != digest:
            failures.append(
                f"{provider}: {wheel.name} is not the wheel the v{version} release published"
            )
    for failure in failures:
        print(failure, file=sys.stderr)
    if failures:
        return 1
    print(f"spec wheel checks ok: {len(wheels)} wheel(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
