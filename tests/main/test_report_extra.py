"""Report row-count extraction edge cases."""

import datetime as dt
from types import SimpleNamespace

from omniload.core.report import _row_counts


def test_finished_normalize_step_without_normalize_info_has_no_counts():
    started_at = dt.datetime.now(tz=dt.timezone.utc)
    trace = SimpleNamespace(
        started_at=started_at,
        last_pipeline_step_trace=lambda step: SimpleNamespace(step_exception=None),
        last_normalize_info=None,
    )
    pipeline = SimpleNamespace(last_trace=trace)

    assert _row_counts(pipeline, started_at) is None
