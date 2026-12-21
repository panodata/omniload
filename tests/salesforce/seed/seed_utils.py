"""Performance data helpers used by the upstream Salesforce mock test fixtures."""

from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Optional

from dlt.common import Decimal

SPREAD_PRIME = 1_000_003
PERF_PERIOD = timedelta(days=730)
PERF_STARTS = (
    datetime(2023, 1, 1, tzinfo=timezone.utc),
    datetime(2023, 7, 1, tzinfo=timezone.utc),
)
PERF_WORDS = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel"]
SECOND = timedelta(seconds=1)
MINUTE = timedelta(minutes=1)


def spread(
    n: int,
    start: datetime,
    period: timedelta,
    unit: timedelta = SECOND,
    prime: int = SPREAD_PRIME,
) -> datetime:
    """A value in `period` after `start` in whole `unit`s, unique for each `n` and out of order."""
    return start + unit * (n * prime % (period // unit))


def perf_description(n: int) -> Optional[str]:
    """Text of up to 40 words, empty for every tenth record."""
    if n % 10 == 0:
        return None
    return " ".join(PERF_WORDS[(n + i) % len(PERF_WORDS)] for i in range(n % 40 + 1))


def perf_values(n: int, start: datetime) -> Dict[str, Any]:
    """Values of the record `n` of a performance table, by kind. None is an empty value."""
    return {
        "number": n,
        "cursor": spread(n, start, PERF_PERIOD),
        "description": perf_description(n),
        "code": f"C{n * 7919 % 100_000:05d}",
        "count": n * 31 % 1000 - 500,
        "amount": Decimal(n * 37 % 1_000_000).scaleb(-2),
        "ratio": n % 1000 / 8,
        "active": n % 3 == 0,
        "due": date(2024, 1, 1) + timedelta(days=n % 730),
        "started_at": start - timedelta(minutes=n),
    }
