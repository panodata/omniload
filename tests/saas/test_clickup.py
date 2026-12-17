"""ClickUp incremental state must carry the requested interval end."""

import inspect

import pendulum

from omniload.source.clickup.adapter import clickup_source


def _tasks_incremental(source):
    return (
        inspect.signature(source.resources["tasks"]._pipe.gen)
        .parameters["date_updated"]
        .default
    )


def test_tasks_incremental_honours_interval_end():
    source = clickup_source(
        api_token="token",
        start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
        end_date=pendulum.datetime(2024, 2, 1, tz="UTC"),
    )

    assert _tasks_incremental(source).end_value == pendulum.datetime(
        2024, 2, 1, tz="UTC"
    )


def test_tasks_incremental_has_no_end_without_interval_end():
    source = clickup_source(
        api_token="token",
        start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    )

    assert _tasks_incremental(source).end_value is None
