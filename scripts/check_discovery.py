"""Check that a provider package offers `cost` and prepared images, in the provider's own environment.

Provider API 1.1 requires `cost` (`limits.cost_final_within_seconds` in discovery), and 1.2
requires prepared images on every Linux class (the four image operations, a `custom_images`
variant `{source: oci, prepared: true}` and `limits.image_context_bytes`), because BoxRouter runs
its own standard image on every provider (https://boxrouter.ai/docs/providers/standard-image).
A provider that states its static discovery is read here, without credentials or I/O: the
discovery must state the manifest's `spec_version`, the cost limit, and from 1.2 what the spec's
own `images_missing` asks for. A provider that states no static discovery is checked by the tester,
which fails such a discovery.

Usage: uv run --project providers/<id> python scripts/check_discovery.py <id>
"""

import sys
from importlib.metadata import entry_points

GROUP = "sandbox_provider_spec.providers"
STANDARD_IMAGE = "https://boxrouter.ai/docs/providers/standard-image"


def minor(spec_version: str) -> int:
    """The minor of `major.minor`; one that does not parse is held to the newest rules."""
    try:
        return int(spec_version.split(".", 1)[1])
    except (IndexError, ValueError):
        return sys.maxsize


def images_failures(provider: str, discovery: object) -> list[str]:
    """What the spec's own reader says each Linux class lacks. A vendored spec wheel that predates
    the minor the provider states cannot check it, which is a failure of its own."""
    try:
        from sandbox_provider_spec.v1.tester import images_missing
    except ImportError:
        return [
            (
                f"{provider}: states spec_version {discovery.spec_version!r}, but its vendored "  # type: ignore[attr-defined]
                "sandbox-provider-spec wheel predates it; vendor a published release that defines it"
            )
        ]
    return [
        f"{provider}: {entry} (Provider API 1.2 requires prepared images on every Linux class; "
        f"see {STANDARD_IMAGE})"
        for entry in images_missing(discovery)
    ]


def check(provider: str) -> list[str]:
    found = [point for point in entry_points(group=GROUP) if point.name == provider]
    if not found:
        return [f"{provider}: no {GROUP} entry point named {provider}"]
    provider_class = found[0].load()
    try:
        discovery = provider_class.static_discovery()
    except NotImplementedError:
        return []
    failures = []
    if discovery.spec_version != provider_class.spec_version:
        failures.append(
            f"{provider}: static discovery states spec_version {discovery.spec_version!r}, "
            f"the manifest {provider_class.spec_version!r}"
        )
    if discovery.limits.cost_final_within_seconds is None:
        failures.append(
            f"{provider}: static discovery offers no cost (limits.cost_final_within_seconds); "
            "Provider API 1.1 requires it"
        )
    if minor(discovery.spec_version) >= 2:
        failures += images_failures(provider, discovery)
    return failures


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    failures = check(sys.argv[1])
    for failure in failures:
        print(failure, file=sys.stderr)
    if failures:
        return 1
    print(f"{sys.argv[1]}: offers cost and what its minor requires")
    return 0


if __name__ == "__main__":
    sys.exit(main())
