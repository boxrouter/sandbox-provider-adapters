"""scripts/check_discovery.py: cost from 1.1, prepared images from 1.2, read by the spec's own reader."""

import importlib.util
import sys
import types
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "check_discovery.py"
SPEC = importlib.util.spec_from_file_location("check_discovery", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
check_discovery = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check_discovery)


def discovery(spec_version: str) -> SimpleNamespace:
    return SimpleNamespace(spec_version=spec_version, limits=SimpleNamespace(cost_final_within_seconds=60))


@pytest.mark.parametrize(("stated", "minor"), [("1.1", 1), ("1.2", 2), ("1.12", 12), ("x", sys.maxsize)])
def test_the_minor_of_a_stated_version(stated: str, minor: int) -> None:
    assert check_discovery.minor(stated) == minor


def test_a_1_2_discovery_is_judged_by_the_spec_readers_images_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    tester = types.ModuleType("sandbox_provider_spec.v1.tester")
    tester.images_missing = lambda found: ("default: image.prepare",) if found.spec_version == "1.2" else ()  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "sandbox_provider_spec.v1.tester", tester)
    failures = check_discovery.images_failures("acme", discovery("1.2"))
    assert failures == [
        (
            "acme: default: image.prepare (Provider API 1.2 requires prepared images on every Linux "
            "class; see https://boxrouter.ai/docs/providers/standard-image)"
        )
    ]
    assert check_discovery.images_failures("acme", discovery("1.3")) == []


def test_a_vendored_wheel_that_predates_the_stated_minor_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "sandbox_provider_spec.v1.tester", types.ModuleType("old_tester"))
    (failure,) = check_discovery.images_failures("acme", discovery("1.2"))
    assert "predates it; vendor a published release that defines it" in failure
