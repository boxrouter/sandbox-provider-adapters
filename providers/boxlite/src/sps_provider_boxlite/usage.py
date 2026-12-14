# SPDX-License-Identifier: PolyForm-Shield-1.0.0

from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from typing import Any

from sandbox_provider_spec.v1 import Cost, CostLine, SpsError

from .cloud import timestamp

COST_FINAL_WITHIN_SECONDS = 600


def usage_cost(
    sandbox_id: str,
    document: dict[str, Any],
    *,
    box: dict[str, Any] | None,
    response_date: str | None,
) -> Cost:
    try:
        latest_end, lines = _period_lines(document["periods"])
        # A stopped Box can have old archived compute periods while still billing disk.
        final = False
        if latest_end is None:
            if box is None:
                raise SpsError("unavailable", "BoxLite has no timestamp for the empty usage record")
            as_of = timestamp(box["created_at"])
        else:
            as_of = latest_end
            if box is None:
                now = parsedate_to_datetime(response_date) if response_date else datetime.now(UTC)
                final = now - latest_end >= timedelta(seconds=COST_FINAL_WITHIN_SECONDS)
        return Cost(
            sandbox_id=sandbox_id,
            status="final" if final else "accruing",
            total_usd=None,
            source="usage",
            as_of=as_of,
            lines=tuple(lines),
        )
    except (KeyError, TypeError, ValueError, AttributeError, InvalidOperation, OverflowError):
        raise SpsError("provider_error", "BoxLite Cloud returned invalid usage data") from None


def _period_lines(periods: list[dict[str, Any]]) -> tuple[datetime | None, list[CostLine]]:
    latest_end = None
    lines = []
    for period in periods:
        start = timestamp(period["start_at"])
        end = timestamp(period["end_at"])
        if end <= start or (latest_end is not None and start < latest_end):
            raise ValueError("usage periods must be ordered and non-overlapping")
        latest_end = end
        duration = Decimal((end - start) // timedelta(microseconds=1)) / 1_000_000
        for item, field, unit in (
            ("cpu", "cpu", "vcpu_second"),
            ("memory", "memory_gib", "gib_second"),
            ("disk", "disk_gib", "gib_second"),
        ):
            allocation = Decimal(str(period[field]))
            if not allocation.is_finite() or allocation < 0:
                raise ValueError("allocation must be finite and nonnegative")
            if allocation:
                lines.append(CostLine(item, None, allocation * duration, unit, start, end))
    return latest_end, lines
