"""The Arrow loader must send a cursor filter MongoDB can actually match.

`CollectionArrowLoader.load_documents` merges the caller filter into the
incremental filter built by `CollectionLoader._filter_op`, but it used to pass
the bare caller filter to `find_raw_batches`. An incremental Arrow run therefore
re-read the whole collection on every resume, and a `limit` was applied before
the incremental read. dlt filters and deduplicates after the read, so the
visible rows were not duplicated; the cost was the repeated full scan. The
parallel loader already passed the merged filter.

The loaders stringify ObjectId and Decimal128 values, so a resumed run has a
string as its stored cursor. MongoDB matches by BSON type, so the filter has to
offer the original BSON representation too.
"""

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, cast

import pytest
from bson.decimal128 import Decimal128
from bson.objectid import ObjectId

pytest.importorskip("pymongoarrow")

from omniload.source.mongodb.helpers import CollectionArrowLoader  # noqa: E402

OBJECT_ID_START = "507f1f77bcf86cd799439011"
OBJECT_ID_END = "507f1f77bcf86cd799439099"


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
    """Records filters and answers the Decimal128 cursor probe."""

    def __init__(self, *, decimal_cursor: bool = False):
        self.filters = []
        self.probes = []
        self.decimal_cursor = decimal_cursor

    def find_one(self, filter, projection=None):
        self.probes.append(filter)
        return {"_id": 1} if self.decimal_cursor else None

    def find_raw_batches(self, *args, **kwargs):
        self.filters.append(kwargs.get("filter", args[0] if args else None))
        return FakeCursor()


class FakeCollectionWithoutFindOne:
    """A fake collection without support for the Decimal128 probe."""

    def __init__(self):
        self.filters = []

    def find_raw_batches(self, *args, **kwargs):
        self.filters.append(kwargs.get("filter", args[0] if args else None))
        return FakeCursor()


def _incremental(
    last_value,
    *,
    cursor_path="updated_at",
    end_value=None,
    last_value_func=max,
    row_order="asc",
):
    return SimpleNamespace(
        cursor_path=cursor_path,
        last_value=last_value,
        end_value=end_value,
        last_value_func=last_value_func,
        row_order=row_order,
        primary_key="_id",
    )


def _loader(collection, incremental):
    return CollectionArrowLoader(
        cast(Any, None),
        cast(Any, collection),
        100,
        cast(Any, incremental),
    )


@pytest.mark.parametrize(
    "last_value",
    [
        datetime(2024, 1, 1, tzinfo=timezone.utc),
        "2024-01-01T00:00:00+00:00",
        42,
        2.5,
    ],
    ids=["datetime", "string", "integer", "float"],
)
def test_load_documents_passes_the_incremental_filter(last_value):
    collection = FakeCollection()
    loader = _loader(collection, _incremental(last_value))

    assert list(loader.load_documents({})) == []

    assert collection.filters == [{"updated_at": {"$gte": last_value}}]


def test_load_documents_merges_the_caller_filter_with_the_incremental_filter():
    last_value = datetime(2024, 1, 1, tzinfo=timezone.utc)
    collection = FakeCollection()
    loader = _loader(collection, _incremental(last_value))

    assert list(loader.load_documents({"status": "active"})) == []

    assert collection.filters == [
        {"updated_at": {"$gte": last_value}, "status": "active"}
    ]


def test_object_id_cursor_filters_both_the_string_and_the_object_id():
    collection = FakeCollection()
    loader = _loader(collection, _incremental(OBJECT_ID_START, cursor_path="_id"))

    assert list(loader.load_documents({})) == []

    assert collection.filters == [
        {
            "$or": [
                {"_id": {"$gte": OBJECT_ID_START}},
                {"_id": {"$gte": ObjectId(OBJECT_ID_START)}},
            ]
        }
    ]
    assert collection.probes == []


def test_object_id_cursor_on_a_non_id_field_filters_both_representations():
    """ObjectId values can be stored in any field, not only in `_id`."""
    collection = FakeCollection()
    loader = _loader(collection, _incremental(OBJECT_ID_START, cursor_path="ref"))

    assert list(loader.load_documents({})) == []

    assert collection.filters == [
        {
            "$or": [
                {"ref": {"$gte": OBJECT_ID_START}},
                {"ref": {"$gte": ObjectId(OBJECT_ID_START)}},
            ]
        }
    ]


def test_a_plain_24_character_hex_string_keeps_the_string_branch():
    """A real text field with a 24-hex value still matches by its string."""
    collection = FakeCollection()
    loader = _loader(collection, _incremental(OBJECT_ID_START, cursor_path="code"))

    assert list(loader.load_documents({})) == []

    assert collection.filters == [
        {
            "$or": [
                {"code": {"$gte": OBJECT_ID_START}},
                {"code": {"$gte": ObjectId(OBJECT_ID_START)}},
            ]
        }
    ]


def test_object_id_cursor_converts_end_bounds_in_every_or_branch():
    collection = FakeCollection()
    loader = _loader(
        collection,
        _incremental(OBJECT_ID_START, cursor_path="_id", end_value=OBJECT_ID_END),
    )

    assert list(loader.load_documents({})) == []

    assert collection.filters == [
        {
            "$or": [
                {"_id": {"$gte": OBJECT_ID_START, "$lt": OBJECT_ID_END}},
                {
                    "_id": {
                        "$gte": ObjectId(OBJECT_ID_START),
                        "$lt": ObjectId(OBJECT_ID_END),
                    }
                },
            ]
        }
    ]


def test_min_cursor_preserves_lte_and_gt_in_every_or_branch():
    collection = FakeCollection()
    loader = _loader(
        collection,
        _incremental(
            OBJECT_ID_START,
            cursor_path="_id",
            end_value=OBJECT_ID_END,
            last_value_func=min,
            row_order="desc",
        ),
    )

    assert list(loader.load_documents({})) == []

    assert collection.filters == [
        {
            "$or": [
                {"_id": {"$lte": OBJECT_ID_START, "$gt": OBJECT_ID_END}},
                {
                    "_id": {
                        "$lte": ObjectId(OBJECT_ID_START),
                        "$gt": ObjectId(OBJECT_ID_END),
                    }
                },
            ]
        }
    ]


def test_decimal128_cursor_filters_the_decimal128_value():
    last_value = "12.34"
    collection = FakeCollection(decimal_cursor=True)
    loader = _loader(collection, _incremental(last_value, cursor_path="amount"))

    assert list(loader.load_documents({})) == []
    assert list(loader.load_documents({})) == []

    assert (
        collection.filters
        == [
            {
                "$or": [
                    {"amount": {"$gte": last_value}},
                    {"amount": {"$gte": Decimal128(last_value)}},
                ]
            }
        ]
        * 2
    )
    # The probe runs once per loader, not once per load.
    assert collection.probes == [{"amount": {"$type": "decimal"}}]


def test_decimal128_cursor_converts_end_bounds_in_every_or_branch():
    last_value = "12.34"
    end_value = "99.99"
    collection = FakeCollection(decimal_cursor=True)
    loader = _loader(
        collection,
        _incremental(last_value, cursor_path="amount", end_value=end_value),
    )

    assert list(loader.load_documents({})) == []

    assert collection.filters == [
        {
            "$or": [
                {"amount": {"$gte": last_value, "$lt": end_value}},
                {
                    "amount": {
                        "$gte": Decimal128(last_value),
                        "$lt": Decimal128(end_value),
                    }
                },
            ]
        }
    ]


def test_decimal_cursor_without_a_probe_falls_back_to_the_stored_string():
    last_value = "12.34"
    collection = FakeCollectionWithoutFindOne()
    loader = _loader(collection, _incremental(last_value, cursor_path="amount"))

    assert list(loader.load_documents({})) == []

    assert collection.filters == [{"amount": {"$gte": last_value}}]


def test_unparseable_string_on_a_decimal_field_keeps_the_stored_string():
    last_value = "not-a-decimal"
    collection = FakeCollection(decimal_cursor=True)
    loader = _loader(collection, _incremental(last_value, cursor_path="amount"))

    assert list(loader.load_documents({})) == []

    assert collection.filters == [{"amount": {"$gte": last_value}}]


def test_object_id_end_bound_is_converted_for_the_string_branch():
    collection = FakeCollection()
    loader = _loader(
        collection,
        _incremental(
            OBJECT_ID_START,
            cursor_path="_id",
            end_value=ObjectId(OBJECT_ID_END),
        ),
    )

    assert list(loader.load_documents({})) == []

    assert collection.filters == [
        {
            "$or": [
                {"_id": {"$gte": OBJECT_ID_START, "$lt": OBJECT_ID_END}},
                {
                    "_id": {
                        "$gte": ObjectId(OBJECT_ID_START),
                        "$lt": ObjectId(OBJECT_ID_END),
                    }
                },
            ]
        }
    ]


def test_an_unrecognized_last_value_func_builds_no_filter():
    collection = FakeCollection()
    loader = _loader(collection, _incremental(42, last_value_func=None))

    assert list(loader.load_documents({})) == []

    assert collection.filters == [{}]


def test_a_caller_filter_is_merged_next_to_the_or_filter():
    collection = FakeCollection()
    loader = _loader(collection, _incremental(OBJECT_ID_START, cursor_path="_id"))

    assert list(loader.load_documents({"status": "active"})) == []

    assert collection.filters == [
        {
            "$or": [
                {"_id": {"$gte": OBJECT_ID_START}},
                {"_id": {"$gte": ObjectId(OBJECT_ID_START)}},
            ],
            "status": "active",
        }
    ]


def test_a_caller_or_filter_is_rejected_instead_of_overwriting_the_cursor_or():
    collection = FakeCollection()
    loader = _loader(collection, _incremental(OBJECT_ID_START, cursor_path="_id"))

    with pytest.raises(ValueError, match="already used by the incremental"):
        list(loader.load_documents({"$or": [{"status": "active"}]}))

    assert collection.filters == []


def test_an_overlapping_cursor_filter_is_rejected():
    last_value = datetime(2024, 1, 1, tzinfo=timezone.utc)
    collection = FakeCollection()
    loader = _loader(collection, _incremental(last_value))

    with pytest.raises(ValueError, match="already used by the incremental"):
        list(loader.load_documents({"updated_at": {"$gte": last_value}}))

    assert collection.filters == []
