"""Unit behavior of reshape engines without a source or destination."""

from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa
import pytest
from bson import Decimal128, ObjectId

from omniload.codec.reshape import (
    ReshapeMapper,
    _to_jsonish,
    create_reshape_mapper,
)


def test_batch_mapper_yields_its_function_directly():
    def batch(table):
        yield from ()

    mapper = ReshapeMapper(fn=batch, batch=True)

    assert mapper.as_yield_map() is batch


def test_jq_mapper_transforms_a_document():
    pytest.importorskip("tikray")
    mapper = create_reshape_mapper("jq:{id: ._id}")

    assert mapper.fn({"_id": "abc"}) == {"id": "abc"}


def test_polars_mapper_selects_columns_from_an_arrow_batch():
    pytest.importorskip("macropipe")
    pytest.importorskip("polars")
    mapper = create_reshape_mapper("polars:select:_id,name")
    table = pa.table({"_id": [1, 2], "name": ["a", "b"], "extra": [9, 8]})

    assert list(mapper.fn(table)) == [{"_id": 1, "name": "a"}, {"_id": 2, "name": "b"}]


def test_polars_mapper_refuses_a_non_table_arrow_item():
    pytest.importorskip("macropipe")
    pytest.importorskip("polars")
    mapper = create_reshape_mapper("polars:select:_id")

    with pytest.raises(TypeError, match="expected an Arrow table batch"):
        list(mapper.fn(pa.array([1, 2])))


def test_polars_custom_recipes_flatten_points_and_cast_numbers():
    pytest.importorskip("macropipe")
    pytest.importorskip("polars")
    mapper = create_reshape_mapper(
        "polars:"
        "geojson_point_flatten:address:lng:lat\n"
        "cast_number:price,weekly\n"
        "select:lng,lat,price,weekly"
    )
    table = pa.table(
        {
            "address": [
                {"location": {"coordinates": [1.5, 2.5]}},
                None,
            ],
            "price": ["12.5", "None"],
            "weekly": [None, "abc"],
        }
    )

    rows = list(mapper.fn(table))

    assert rows[0] == {"lng": 1.5, "lat": 2.5, "price": 12.5, "weekly": None}
    assert rows[1]["lng"] is None
    assert rows[1]["lat"] is None
    assert rows[1]["price"] is None
    assert rows[1]["weekly"] is None


def test_to_jsonish_converts_nested_values_and_scalars():
    identifier = ObjectId()
    day = date(2026, 1, 2)
    moment = datetime(2026, 1, 2, 3, 4, 5)

    value = _to_jsonish(
        {
            "none": None,
            "text": "x",
            "int": 1,
            "float": 1.5,
            "bool": True,
            "decimal128": Decimal128("1.25"),
            "decimal": Decimal("2.5"),
            "object_id": identifier,
            "date": day,
            "datetime": moment,
            "list": [Decimal("3.5"), (identifier,)],
        }
    )

    assert value == {
        "none": None,
        "text": "x",
        "int": 1,
        "float": 1.5,
        "bool": True,
        "decimal128": 1.25,
        "decimal": 2.5,
        "object_id": str(identifier),
        "date": "2026-01-02",
        "datetime": "2026-01-02T03:04:05",
        "list": [3.5, [str(identifier)]],
    }


def test_to_jsonish_refuses_a_value_it_cannot_serialize():
    with pytest.raises(TypeError, match="cannot serialize bytes"):
        _to_jsonish(b"raw")
