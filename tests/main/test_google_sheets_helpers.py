from types import SimpleNamespace

import dlt
import pendulum
import pytest

from omniload.source.google_sheets.helpers.data_processing import (
    get_data_types,
    get_range_headers,
    process_range,
)


@pytest.fixture
def fake_source_schema(monkeypatch):
    """Provide the dlt naming context required by ``get_range_headers``."""
    naming = SimpleNamespace(normalize_identifier=staticmethod(str.lower))
    schema = SimpleNamespace(naming=naming)
    monkeypatch.setattr(dlt.current, "source_schema", lambda: schema)


@pytest.mark.parametrize(
    "blank_cell",
    [
        {},
        {"effectiveValue": {}},
        {"effectiveValue": {"stringValue": ""}, "formattedValue": ""},
    ],
)
def test_get_range_headers_auto_names_blank_cells(fake_source_schema, blank_cell):
    headers_metadata = [
        {"effectiveValue": {"stringValue": "Name"}, "formattedValue": "Name"},
        blank_cell,
        {"effectiveValue": {"stringValue": "Value"}, "formattedValue": "Value"},
    ]

    assert get_range_headers(headers_metadata, "Sheet1!A1:C1") == [
        "Name",
        "col_2",
        "Value",
    ]


@pytest.mark.parametrize(
    ("header", "expected_value"),
    [
        ({"effectiveValue": {"numberValue": 42}, "formattedValue": "42"}, "'42'"),
        ({"effectiveValue": {"numberValue": 42}}, "numberValue"),
        ({"effectiveValue": {"boolValue": True}, "formattedValue": "TRUE"}, "'TRUE'"),
    ],
)
def test_get_range_headers_rejects_non_string_header(
    fake_source_schema, header, expected_value
):
    headers_metadata = [
        {"effectiveValue": {"stringValue": "Name"}, "formattedValue": "Name"},
        header,
    ]

    with pytest.raises(ValueError) as excinfo:
        get_range_headers(headers_metadata, "Sheet1!A1:B1")

    message = str(excinfo.value)
    assert "Sheet1!A1:B1" in message
    assert "position 2" in message
    assert expected_value in message
    assert "not a string" in message


def test_get_range_headers_rejects_duplicate_normalized_headers(fake_source_schema):
    headers_metadata = [
        {"effectiveValue": {"stringValue": "Foo"}, "formattedValue": "Foo"},
        {"effectiveValue": {"stringValue": "foo"}, "formattedValue": "foo"},
    ]

    with pytest.raises(ValueError) as excinfo:
        get_range_headers(headers_metadata, "Sheet1!A1:B1")

    message = str(excinfo.value)
    assert "Sheet1!A1:B1" in message
    assert "Duplicate normalized headers: ['foo']" in message
    assert "Foo->foo" in message
    assert "foo->foo" in message


def test_process_range_pads_short_rows_with_none():
    rows = [["alice", 42]]
    headers = ["name", "age", "note"]

    assert list(process_range(rows, headers, [None, None, None])) == [
        {"name": "alice", "age": 42, "note": None}
    ]


def test_process_range_converts_normal_row():
    rows = [["alice", 42, ""]]
    headers = ["name", "age", "note"]

    assert list(process_range(rows, headers, [None, None, None])) == [
        {"name": "alice", "age": 42, "note": None}
    ]


def test_process_range_drops_values_beyond_headers():
    rows = [["alice", 42, "ignored"]]
    headers = ["name", "age"]

    assert list(process_range(rows, headers, [None, None])) == [
        {"name": "alice", "age": 42}
    ]


def test_get_data_types_keeps_one_entry_per_column():
    data_row = [
        {"effectiveFormat": {"numberFormat": {"type": "NUMBER"}}},
        {"effectiveFormat": {"numberFormat": {"type": "DATE_TIME"}}},
        {"effectiveFormat": {"numberFormat": {"type": "TEXT"}}},
        {"effectiveFormat": {"numberFormat": {"type": "DATE"}}},
    ]

    assert get_data_types(data_row) == [None, "timestamp", None, "date"]


def test_get_data_types_keeps_number_before_date_aligned():
    headers = ["count", "created_at"]
    rows = [[42, 45000]]
    data_types = get_data_types(
        [
            {"effectiveFormat": {"numberFormat": {"type": "NUMBER"}}},
            {"effectiveFormat": {"numberFormat": {"type": "DATE_TIME"}}},
        ]
    )

    assert list(process_range(rows, headers, data_types)) == [
        {
            "count": 42,
            "created_at": pendulum.datetime(2023, 3, 15, tz="UTC"),
        }
    ]
