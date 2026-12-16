"""The sequential Arrow loader must pass the incremental filter to MongoDB.

`CollectionArrowLoader.load_documents` merges the caller filter into the
incremental filter built by `CollectionLoader._filter_op`, but it used to pass
the bare caller filter to `find_raw_batches`. An incremental Arrow run therefore
re-read the whole collection and appended duplicate rows. The parallel loader
already passed the merged filter.
"""

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, cast

import pytest

pytest.importorskip("pymongoarrow")

from omniload.source.mongodb.helpers import CollectionArrowLoader  # noqa: E402


class FakeCursor:
    """Just enough of a PyMongo cursor for an empty `find_raw_batches` result."""

    def __init__(self):
        self.sort_op = []

    def sort(self, sort_op):
        self.sort_op = sort_op
        return self

    def __iter__(self):
        return iter(())


class FakeCollection:
    """Records the filter `find_raw_batches` receives."""

    def __init__(self):
        self.filters = []

    def find_raw_batches(self, *args, **kwargs):
        self.filters.append(kwargs.get("filter", args[0] if args else None))
        return FakeCursor()


def _incremental(last_value):
    return SimpleNamespace(
        cursor_path="updated_at",
        last_value=last_value,
        end_value=None,
        last_value_func=max,
        row_order="asc",
        primary_key="_id",
    )


@pytest.mark.parametrize(
    "last_value",
    [
        datetime(2024, 1, 1, tzinfo=timezone.utc),
        "2024-01-01T00:00:00+00:00",
    ],
    ids=["datetime", "string"],
)
def test_load_documents_passes_the_incremental_filter(last_value):
    collection = FakeCollection()
    loader = CollectionArrowLoader(
        cast(Any, None),
        cast(Any, collection),
        100,
        cast(Any, _incremental(last_value)),
    )

    assert list(loader.load_documents({})) == []

    assert collection.filters == [{"updated_at": {"$gte": last_value}}]


def test_load_documents_merges_the_caller_filter_with_the_incremental_filter():
    last_value = datetime(2024, 1, 1, tzinfo=timezone.utc)
    collection = FakeCollection()
    loader = CollectionArrowLoader(
        cast(Any, None),
        cast(Any, collection),
        100,
        cast(Any, _incremental(last_value)),
    )

    assert list(loader.load_documents({"status": "active"})) == []

    assert collection.filters == [
        {"updated_at": {"$gte": last_value}, "status": "active"}
    ]
