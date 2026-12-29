import datetime
import sqlite3
from decimal import Decimal

import dlt
import pytest
from dlt.common.destination.exceptions import DestinationTerminalException
from smartsheet.models import Column, Sheet

import omniload.target.smartsheet.adapter as adapter
from omniload.api import run_ingest
from omniload.core.factory import SourceDestinationFactory
from omniload.core.registry import destinations
from omniload.error import ValidationError
from omniload.target.smartsheet.api import SmartsheetDestination

SMARTSHEET_URI = "smartsheet://?access_token=test-token"


def test_destination_is_registered():
    assert destinations["smartsheet"] is SmartsheetDestination


def test_dlt_run_params_returns_sheet_id():
    assert SmartsheetDestination().dlt_run_params(
        SMARTSHEET_URI, "1234567890123456"
    ) == {"table_name": "1234567890123456"}


def test_non_numeric_sheet_id_is_rejected():
    with pytest.raises(ValidationError, match="numeric sheet ID"):
        SmartsheetDestination().dlt_run_params(SMARTSHEET_URI, "abc")


def test_missing_access_token_is_rejected():
    with pytest.raises(ValueError, match="access_token"):
        SmartsheetDestination().dlt_dest("smartsheet://", dest_table="123")


def test_merge_is_not_supported():
    assert SmartsheetDestination().supports_merge() is False


def test_full_refresh_is_refused():
    refusal = SmartsheetDestination().full_refresh_refusal()
    assert "--full-refresh" in refusal
    assert "--incremental-strategy append" in refusal


class FakeSheets:
    def __init__(self, sheet):
        self.sheet = sheet
        self.add_calls = []
        self.get_sheet_calls = 0
        self.get_columns_calls = 0

    def get_sheet(self, sheet_id, **kwargs):
        self.get_sheet_calls += 1
        return self.sheet

    def get_columns(self, sheet_id, **kwargs):
        self.get_columns_calls += 1
        return type("Columns", (), {"data": list(self.sheet.columns)})()

    def add_rows(self, sheet_id, rows):
        self.add_calls.append((sheet_id, list(rows)))
        return {"result": []}


class FakeClient:
    sheet = None
    instances = []

    def __init__(self, access_token):
        self.access_token = access_token
        self.Sheets = FakeSheets(self.sheet)
        FakeClient.instances.append(self)

    def errors_as_exceptions(self, flag):
        pass


@pytest.fixture(autouse=True)
def clear_column_cache():
    adapter._standalone_columns.clear()


@pytest.fixture
def smartsheet_client(monkeypatch):
    FakeClient.instances = []
    monkeypatch.setattr(adapter.smartsheet, "Smartsheet", FakeClient)
    return FakeClient


def _column(id, title, type):
    return Column({"id": id, "title": title, "type": type, "index": id})


def _sheet(*columns):
    return Sheet({"id": 123, "name": "Target", "columns": list(columns), "rows": []})


def _insert(items, table):
    destination = adapter.smartsheet_insert(access_token="token")  # noqa: S106
    insert = destination.config_params["destination_callable"]
    insert(items, table, "token")


def _table(write_disposition="append", name="123"):
    return {"name": name, "write_disposition": write_disposition, "columns": {}}


def test_append_maps_columns_and_converts_values(smartsheet_client):
    smartsheet_client.sheet = _sheet(
        _column(11, "Task Name", "TEXT_NUMBER"),
        _column(22, "Status", "PICKLIST"),
        _column(33, "Done", "CHECKBOX"),
        _column(44, "Due", "DATE"),
    )
    _insert(
        [
            {
                "_row_id": 999,
                "_dlt_load_id": "x",
                "Task Name": "Alpha",
                "Status": "Open",
                "Done": "false",
                "Due": datetime.date(2026, 1, 2),
            }
        ],
        _table(),
    )

    client = smartsheet_client.instances[-1]
    assert len(client.Sheets.add_calls) == 1
    sheet_id, rows = client.Sheets.add_calls[0]
    assert sheet_id == 123
    assert len(rows) == 1
    assert rows[0].to_bottom is True
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {
        11: "Alpha",
        22: "Open",
        33: False,
        44: "2026-01-02",
    }


def test_missing_column_is_refused(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    with pytest.raises(DestinationTerminalException, match="Priority"):
        _insert([{"Task": "A", "Priority": "High"}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_unsupported_column_type_is_refused_before_writing(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Attendees", "MULTI_CONTACT_LIST"))
    with pytest.raises(DestinationTerminalException, match="MULTI_CONTACT_LIST"):
        _insert([{"Attendees": "a@example.com"}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_duplicate_column_title_is_refused(smartsheet_client):
    smartsheet_client.sheet = _sheet(
        _column(11, "Task", "TEXT_NUMBER"),
        _column(12, "Task", "TEXT_NUMBER"),
    )
    with pytest.raises(DestinationTerminalException, match="duplicate"):
        _insert([{"Task": "A"}], _table())


def test_sheet_without_columns_is_refused(smartsheet_client):
    smartsheet_client.sheet = _sheet()
    with pytest.raises(DestinationTerminalException, match="no columns"):
        _insert([{"Task": "A"}], _table())


def test_non_append_disposition_is_refused(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    with pytest.raises(DestinationTerminalException, match="append"):
        _insert([{"Task": "A"}], _table(write_disposition="replace"))
    assert smartsheet_client.instances == []


def test_case_insensitive_column_match(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    _insert([{"task": "A"}], _table())
    _, rows = smartsheet_client.instances[-1].Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {11: "A"}


def test_input_columns_mapping_to_the_same_sheet_column_are_refused(
    smartsheet_client,
):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    with pytest.raises(DestinationTerminalException, match="both map"):
        _insert([{"Task": "A", "task": "B"}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


DEST_URI = "smartsheet://?access_token=test-token"


def _csv_source(tmp_path):
    source = tmp_path / "people.csv"
    source.write_text("Task,Status\nAlpha,Open\n")
    return f"csv://{source}"


def test_merge_is_refused_before_loading(tmp_path):
    source_db = tmp_path / "source.db"
    with sqlite3.connect(source_db) as conn:
        conn.execute("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT)")
        conn.execute("INSERT INTO people VALUES (1, 'Alice')")

    with pytest.raises(ValidationError) as exc:
        run_ingest(
            source_uri=f"sqlite:///{source_db}",
            source_table="main.people",
            dest_uri=DEST_URI,
            dest_table="123",
            incremental_strategy="merge",
            dry_run=True,
        )
    assert "cannot load with a merge write disposition" in str(exc.value)
    assert "or 'replace'" not in str(exc.value)


def test_full_refresh_is_refused_by_run_ingest(tmp_path):
    with pytest.raises(ValidationError, match="--full-refresh"):
        run_ingest(
            source_uri=_csv_source(tmp_path),
            source_table="people",
            dest_uri=DEST_URI,
            dest_table="123",
            full_refresh=True,
            dry_run=True,
        )


def test_destination_table_must_be_explicit(tmp_path):
    with pytest.raises(ValidationError, match="requires an explicit --dest-table"):
        run_ingest(
            source_uri=_csv_source(tmp_path),
            source_table="people",
            dest_uri=DEST_URI,
            dry_run=True,
        )


def test_missing_access_token_is_refused(tmp_path):
    with pytest.raises(ValidationError, match="access_token"):
        run_ingest(
            source_uri=_csv_source(tmp_path),
            source_table="people",
            dest_uri="smartsheet://",
            dest_table="123",
            dry_run=True,
        )


def test_append_loads_rows_into_sheet(tmp_path, smartsheet_client):
    smartsheet_client.sheet = _sheet(
        _column(11, "Task", "TEXT_NUMBER"),
        _column(22, "Status", "TEXT_NUMBER"),
    )
    run_ingest(
        source_uri=_csv_source(tmp_path),
        source_table="people",
        dest_uri=DEST_URI,
        dest_table="123",
        incremental_strategy="append",
        pipelines_dir=str(tmp_path / "pipelines"),
        progress="log",
    )

    client = smartsheet_client.instances[-1]
    assert len(client.Sheets.add_calls) == 1
    sheet_id, rows = client.Sheets.add_calls[0]
    assert sheet_id == 123
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {
        11: "Alpha",
        22: "Open",
    }


def test_decimal_value_is_written_as_a_number(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Amount", "TEXT_NUMBER"))
    _insert([{"Amount": Decimal("12.50")}], _table())

    _, rows = smartsheet_client.instances[-1].Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {11: 12.5}


def test_high_precision_decimal_stays_text(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Amount", "TEXT_NUMBER"))
    _insert([{"Amount": Decimal("1.234567890123456789")}], _table())

    _, rows = smartsheet_client.instances[-1].Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {
        11: "1.234567890123456789"
    }


def test_large_integer_decimal_stays_text(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "ID", "TEXT_NUMBER"))
    _insert([{"ID": Decimal("12345678901234567")}], _table())

    _, rows = smartsheet_client.instances[-1].Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {
        11: "12345678901234567"
    }


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (9007199254740992, 9007199254740992),
        (9007199254740993, "9007199254740993"),
        (-9007199254740993, "-9007199254740993"),
        (9007199254740994.0, "9007199254740994"),
        (True, True),
    ],
)
def test_integer_values_respect_smartsheet_numeric_range(
    smartsheet_client, value, expected
):
    smartsheet_client.sheet = _sheet(_column(11, "ID", "TEXT_NUMBER"))
    _insert([{"ID": value}], _table())

    _, rows = smartsheet_client.instances[-1].Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {11: expected}


def test_datetime_value_for_text_column_is_isoformatted(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "When", "TEXT_NUMBER"))
    _insert(
        [{"When": datetime.datetime(2026, 1, 2, 3, 4, 5)}],
        _table(),
    )

    _, rows = smartsheet_client.instances[-1].Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {
        11: "2026-01-02T03:04:05"
    }


def test_unsupported_value_type_is_refused_before_writing(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    with pytest.raises(DestinationTerminalException, match="Task"):
        _insert([{"Task": {"nested": "value"}}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_text_at_the_smartsheet_limit_is_written(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    value = "x" * 4000
    _insert([{"Task": value}], _table())

    _, rows = smartsheet_client.instances[-1].Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {11: value}


def test_overlong_text_is_refused_before_writing(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    with pytest.raises(DestinationTerminalException, match="4000"):
        _insert([{"Task": "x" * 4001}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_text_limit_counts_utf16_code_units(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    value = "\U0001f600" * 2000
    _insert([{"Task": value}], _table())

    _, rows = smartsheet_client.instances[-1].Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {11: value}


def test_text_over_the_utf16_limit_is_refused(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    with pytest.raises(DestinationTerminalException, match="4000"):
        _insert([{"Task": "\U0001f600" * 2001}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_out_of_range_integer_with_overlong_text_is_refused(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "ID", "TEXT_NUMBER"))
    with pytest.raises(DestinationTerminalException, match="4000"):
        _insert([{"ID": int("9" * 4001)}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_nested_value_for_date_column_is_refused(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Due", "DATE"))
    with pytest.raises(DestinationTerminalException, match="Due"):
        _insert([{"Due": {"day": 1}}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_invalid_checkbox_is_refused(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Done", "CHECKBOX"))
    with pytest.raises(DestinationTerminalException) as exc:
        _insert([{"Done": "maybe"}], _table())
    assert "CHECKBOX" in str(exc.value)
    assert "maybe" not in str(exc.value)
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_multi_picklist_is_refused(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Tags", "MULTI_PICKLIST"))
    with pytest.raises(DestinationTerminalException, match="MULTI_PICKLIST"):
        _insert([{"Tags": "a,b"}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_failed_row_writes_no_rows_from_batch(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    with pytest.raises(DestinationTerminalException, match="Task"):
        _insert([{"Task": "A"}, {"Task": ["nested"]}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_columns_are_cached_between_batches(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    destination = adapter.smartsheet_insert(access_token="token")  # noqa: S106
    insert = destination.config_params["destination_callable"]
    insert([{"Task": "A"}], _table(), "token")

    smartsheet_client.sheet = _sheet(_column(22, "Other", "TEXT_NUMBER"))
    insert([{"Task": "B"}], _table(), "token")

    first, second = smartsheet_client.instances
    assert first.Sheets.get_columns_calls == 1
    assert second.Sheets.get_columns_calls == 0
    _, rows = second.Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {11: "B"}


def test_replace_is_refused_before_loading(tmp_path):
    source_db = tmp_path / "source.db"
    with sqlite3.connect(source_db) as conn:
        conn.execute("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT)")
        conn.execute("INSERT INTO people VALUES (1, 'Alice')")

    with pytest.raises(
        ValidationError, match="cannot load with a replace write disposition"
    ):
        run_ingest(
            source_uri=f"sqlite:///{source_db}",
            source_table="main.people",
            dest_uri=DEST_URI,
            dest_table="123",
            dry_run=True,
        )


def test_non_numeric_sheet_id_fails_dry_run(tmp_path):
    with pytest.raises(ValidationError, match="numeric sheet ID"):
        run_ingest(
            source_uri=_csv_source(tmp_path),
            source_table="people",
            dest_uri=DEST_URI,
            dest_table="abc",
            dry_run=True,
        )


def test_iso_date_string_is_accepted(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Due", "DATE"))
    _insert([{"Due": "2026-01-02"}], _table())

    _, rows = smartsheet_client.instances[-1].Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {11: "2026-01-02"}


@pytest.mark.parametrize("value", ["not a date", "20260102", "2026-W01-5"])
def test_invalid_date_string_is_refused(smartsheet_client, value):
    smartsheet_client.sheet = _sheet(_column(11, "Due", "DATE"))
    with pytest.raises(DestinationTerminalException, match="DATE"):
        _insert([{"Due": value}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_iso_datetime_with_z_is_accepted(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "When", "DATETIME"))
    _insert([{"When": "2026-01-02T03:04:05Z"}], _table())

    _, rows = smartsheet_client.instances[-1].Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {
        11: "2026-01-02T03:04:05Z"
    }


@pytest.mark.parametrize("column_type", ["DATETIME", "ABSTRACT_DATETIME"])
@pytest.mark.parametrize(
    "value",
    ["not a datetime", "20260102T030405", "2026-W01-5T03:04:05"],
)
def test_invalid_datetime_string_is_refused(smartsheet_client, column_type, value):
    smartsheet_client.sheet = _sheet(_column(11, "When", column_type))
    with pytest.raises(DestinationTerminalException, match=column_type):
        _insert([{"When": value}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_unsupported_value_error_omits_the_value(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    with pytest.raises(DestinationTerminalException) as exc:
        _insert([{"Task": {"secret": "payload"}}], _table())
    assert "secret" not in str(exc.value)
    assert "payload" not in str(exc.value)


def test_invalid_value_in_second_batch_leaves_first_batch_written(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    destination = adapter.smartsheet_insert(access_token="token")  # noqa: S106
    insert = destination.config_params["destination_callable"]
    insert([{"Task": f"row {i}"} for i in range(100)], _table(), "token")

    with pytest.raises(DestinationTerminalException):
        insert([{"Task": {"nested": "value"}}], _table(), "token")

    first, second = smartsheet_client.instances
    assert len(first.Sheets.add_calls) == 1
    assert len(first.Sheets.add_calls[0][1]) == 100
    assert second.Sheets.add_calls == []


def test_superscript_sheet_id_is_rejected():
    with pytest.raises(ValidationError, match="numeric sheet ID"):
        SmartsheetDestination().dlt_run_params(SMARTSHEET_URI, "²")


class _DictReplaceSource:
    def handles_incrementality(self) -> bool:
        return True

    def dlt_source(self, uri, table, **kwargs):
        @dlt.resource(name="rows", write_disposition={"disposition": "replace"})
        def rows():
            yield [{"id": 1}]

        return rows()


def test_dict_replace_resource_is_refused(tmp_path, monkeypatch):
    monkeypatch.setattr(
        SourceDestinationFactory, "get_source", lambda self: _DictReplaceSource()
    )
    with pytest.raises(ValidationError) as exc:
        run_ingest(
            source_uri="fake://placeholder",
            source_table="rows",
            dest_uri=DEST_URI,
            dest_table="123",
            incremental_strategy="append",
            pipelines_dir=str(tmp_path / "pipelines"),
            progress="log",
        )
    assert "replace write disposition" in str(exc.value)
    assert "sets that disposition itself" in str(exc.value)


class _MultiTableSource:
    def handles_incrementality(self) -> bool:
        return False

    def produces_multiple_tables(self, uri, table) -> bool:
        return True

    def dlt_source(self, uri, table, **kwargs):
        @dlt.resource(name="rows")
        def rows():
            yield [{"id": 1}]

        return rows()


def test_multiple_table_source_is_refused(monkeypatch):
    monkeypatch.setattr(
        SourceDestinationFactory, "get_source", lambda self: _MultiTableSource()
    )
    with pytest.raises(ValidationError, match="cannot represent multiple"):
        run_ingest(
            source_uri="fake://placeholder",
            source_table="rows",
            dest_uri=DEST_URI,
            dest_table="123",
            dry_run=True,
        )


def test_sql_source_appends_arrow_rows(tmp_path, smartsheet_client):
    smartsheet_client.sheet = _sheet(
        _column(11, "id", "TEXT_NUMBER"),
        _column(22, "name", "TEXT_NUMBER"),
    )
    source_db = tmp_path / "source.db"
    with sqlite3.connect(source_db) as conn:
        conn.execute("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT)")
        conn.execute("INSERT INTO people VALUES (1, 'Alice')")

    run_ingest(
        source_uri=f"sqlite:///{source_db}",
        source_table="main.people",
        dest_uri=DEST_URI,
        dest_table="123",
        incremental_strategy="append",
        pipelines_dir=str(tmp_path / "pipelines"),
        progress="log",
    )

    client = smartsheet_client.instances[-1]
    assert len(client.Sheets.add_calls) == 1
    _, rows = client.Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {
        11: 1,
        22: "Alice",
    }


def test_sql_source_keeps_out_of_range_integer_as_text(tmp_path, smartsheet_client):
    smartsheet_client.sheet = _sheet(
        _column(11, "id", "TEXT_NUMBER"),
        _column(22, "name", "TEXT_NUMBER"),
    )
    source_db = tmp_path / "source.db"
    with sqlite3.connect(source_db) as conn:
        conn.execute("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT)")
        conn.execute("INSERT INTO people VALUES (9007199254740993, 'Alice')")

    run_ingest(
        source_uri=f"sqlite:///{source_db}",
        source_table="main.people",
        dest_uri=DEST_URI,
        dest_table="123",
        incremental_strategy="append",
        pipelines_dir=str(tmp_path / "pipelines"),
        progress="log",
    )

    client = smartsheet_client.instances[-1]
    assert len(client.Sheets.add_calls) == 1
    _, rows = client.Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {
        11: "9007199254740993",
        22: "Alice",
    }
