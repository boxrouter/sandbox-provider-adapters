# SPDX-License-Identifier: PolyForm-Shield-1.0.0

from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from sandbox_provider_spec.v1 import Cost, CostLine, SpsError

from .cloud import timestamp


def usage_cost(
    sandbox_id: str, document: dict[str, Any], *, native_created_at: datetime | None = None
) -> Cost:
    try:
        latest_end, lines = _period_lines(document["periods"])
        as_of = latest_end if latest_end is not None else native_created_at
        if as_of is None:
            raise SpsError("unavailable", "BoxLite has no timestamp for the empty usage record")

        # The caller compares the archived period end with its Box deletion time.
        return Cost(
            sandbox_id=sandbox_id,
            status="accruing",
            total_usd=None,
            source="usage",
            as_of=as_of,
            lines=tuple(lines),
        )
    except (KeyError, TypeError, ValueError, AttributeError, InvalidOperation):
        raise SpsError("provider_error", "BoxLite Cloud returned invalid usage periods") from None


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
