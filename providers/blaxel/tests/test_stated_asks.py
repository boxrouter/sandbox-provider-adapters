# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
"""A create that asks every yes-or-no fact its class states makes the calls of a plain create."""

import pytest
from test_offline import FakeBlaxel

from sps_provider_blaxel import BlaxelProvider

# The public folder tests against the last public spec release, which may not have this module yet.
testing = pytest.importorskip("sandbox_provider_spec.v1.testing")


def over_fake(calls: list[str]) -> BlaxelProvider:
    transport = testing.record_http(FakeBlaxel().transport(), calls)
    return BlaxelProvider({"api_key": "key-1"}, transport=transport)


@pytest.mark.parametrize("sandbox_class", testing.stated_fact_classes(BlaxelProvider))
def test_asking_the_stated_facts_changes_no_create_call(sandbox_class: str) -> None:
    testing.assert_stated_asks_change_no_call(
        BlaxelProvider,
        sandbox_class,
        over_fake,
    )


@pytest.mark.skipif(
    not hasattr(testing, "claimed_ask_classes"), reason="the installed spec release has no helper"
)
def test_a_create_asking_a_claimed_value_is_not_refused() -> None:
    for sandbox_class in testing.claimed_ask_classes(BlaxelProvider):
        testing.assert_claimed_asks_are_accepted(BlaxelProvider, sandbox_class, over_fake)
