"""Legacy row-normalizing and masking filters."""

from datetime import date, datetime

from sqlalchemy import Column, Integer, MetaData, Table

from omniload.codec.filter import (
    cast_set_to_list,
    cast_spanner_types,
    create_masking_filter,
    handle_mysql_empty_dates,
    table_adapter_exclude_columns,
)


def test_cast_set_to_list_converts_sets_in_a_row():
    row = {"tags": {"a", "b"}, "name": "Alice"}

    result = cast_set_to_list(row)

    assert result is row
    assert isinstance(result["tags"], list)
    assert sorted(result["tags"]) == ["a", "b"]
    assert result["name"] == "Alice"


def test_cast_set_to_list_leaves_non_rows_alone():
    value = {"not", "a", "row"}
    assert cast_set_to_list(value) is value


def test_cast_spanner_types_serializes_json_objects():
    from google.cloud.spanner_v1.data_types import JsonObject

    row = {"payload": JsonObject({"a": 1}), "name": "Alice"}

    result = cast_spanner_types(row)

    assert result is row
    assert type(result["payload"]) is dict
    assert result["payload"] == {"a": 1}
    assert result["name"] == "Alice"


def test_cast_spanner_types_leaves_non_rows_alone():
    value = "not a row"
    assert cast_spanner_types(value) is value


def test_handle_mysql_empty_dates_replaces_both_zero_spellings():
    row = {
        "empty_date": "0000-00-00",
        "empty_datetime": "0000-00-00 00:00:00",
        "text": "hello",
        "number": 7,
    }

    result = handle_mysql_empty_dates(row)

    assert result is row
    assert result["empty_date"] == date(1970, 1, 1)
    assert result["empty_datetime"] == datetime(1970, 1, 1, 0, 0, 0)
    assert result["text"] == "hello"
    assert result["number"] == 7


def test_handle_mysql_empty_dates_leaves_non_rows_alone():
    value = "0000-00-00"
    assert handle_mysql_empty_dates(value) is value


def test_table_adapter_exclude_columns_removes_matching_columns():
    metadata = MetaData()
    table = Table("items", metadata, Column("keep", Integer), Column("drop", Integer))

    table_adapter_exclude_columns(["drop"])(table)

    assert [column.name for column in table._columns] == ["keep"]


def test_create_masking_filter_without_masks_is_identity():
    identity = create_masking_filter([])

    value = {"a": 1}
    assert identity(value) is value


def test_create_masking_filter_delegates_to_the_masking_mapper():
    mapper = create_masking_filter(["a:redact"])

    assert mapper({"a": "secret"}) == {"a": "REDACTED"}
