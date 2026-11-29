"""Download the newest public SPS release wheel and verify it against SHA256SUMS.

    python3 scripts/latest_spec_wheel.py --dest DIR

The live suite runs the tester from the wheel this prints, never from a wheel the pull request
vendors. `latest` means the highest `vX.Y.Z` release of the spec repository by version number
(not GitHub's "Latest" mark, which follows creation order). The wheel is checked against the
release's `SHA256SUMS` before its path is printed. It reads only public release data; a
`GH_TOKEN` in the environment is used for the API call when set, to avoid the anonymous rate
limit.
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
TAG = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")
WHEEL = re.compile(r"^sandbox_provider_spec-\d+\.\d+\.\d+-py3-none-any\.whl$")


def get(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"Accept": "application/vnd.github+json"})
    token = os.environ.get("GH_TOKEN")
    if token and url.startswith("https://api.github.com/"):
        request.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(request, timeout=60) as response:
        return response.read()


def newest_wheel(releases: list[dict]) -> tuple[str, str, str]:
    """The highest `vX.Y.Z` release with a wheel: (version, wheel URL, SHA256SUMS URL)."""
    best: tuple[tuple[int, int, int], str, str, str] | None = None
    for release in releases:
        match = TAG.match(release.get("tag_name", ""))
        if not match or release.get("draft"):
            continue
        assets = {a["name"]: a["browser_download_url"] for a in release.get("assets", [])}
        wheels = [name for name in assets if WHEEL.match(name)]
        if len(wheels) != 1 or "SHA256SUMS" not in assets:
            continue
        key = tuple(int(part) for part in match.groups())
        version = ".".join(match.groups())
        if best is None or key > best[0]:
            best = (key, version, assets[wheels[0]], assets["SHA256SUMS"])
    if best is None:
        sys.exit("no vX.Y.Z release of the spec repository carries a wheel")
    _, version, wheel_url, sums_url = best
    return version, wheel_url, sums_url


def check_sums(text: str) -> dict[str, str]:
    """A SHA256SUMS file as {asset name: hex digest}."""
    sums = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 2 and re.fullmatch(r"[0-9a-f]{64}", parts[0]):
            sums[parts[1]] = parts[0]
    return sums


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dest", type=Path, required=True, help="directory to write the wheel into"
    )
    args = parser.parse_args()
    releases = json.loads(
        get(f"https://api.github.com/repos/{SPEC_REPOSITORY}/releases?per_page=50")
    )
    _version, wheel_url, sums_url = newest_wheel(releases)
    sums = check_sums(get(sums_url).decode("utf-8"))
    name = wheel_url.rsplit("/", 1)[-1]
    wheel = get(wheel_url)
    digest = hashlib.sha256(wheel).hexdigest()
    if sums.get(name) != digest:
        sys.exit(f"{name}: sha256 {digest} is not in the release's SHA256SUMS")
    args.dest.mkdir(parents=True, exist_ok=True)
    path = args.dest / name
    path.write_bytes(wheel)
    print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
