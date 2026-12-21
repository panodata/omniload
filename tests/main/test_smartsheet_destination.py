import datetime
import sqlite3

import pytest
from smartsheet.models import Column, Sheet

import omniload.target.smartsheet.adapter as adapter
from omniload.api import run_ingest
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

    def get_sheet(self, sheet_id, **kwargs):
        return self.sheet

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
    with pytest.raises(ValueError, match="Priority"):
        _insert([{"Task": "A", "Priority": "High"}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_unsupported_column_type_is_refused_before_writing(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Attendees", "MULTI_CONTACT_LIST"))
    with pytest.raises(ValueError, match="MULTI_CONTACT_LIST"):
        _insert([{"Attendees": "a@example.com"}], _table())
    assert smartsheet_client.instances[-1].Sheets.add_calls == []


def test_duplicate_column_title_is_refused(smartsheet_client):
    smartsheet_client.sheet = _sheet(
        _column(11, "Task", "TEXT_NUMBER"),
        _column(12, "Task", "TEXT_NUMBER"),
    )
    with pytest.raises(ValueError, match="duplicate"):
        _insert([{"Task": "A"}], _table())


def test_sheet_without_columns_is_refused(smartsheet_client):
    smartsheet_client.sheet = _sheet()
    with pytest.raises(ValueError, match="no columns"):
        _insert([{"Task": "A"}], _table())


def test_non_append_disposition_is_refused(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    with pytest.raises(ValueError, match="append"):
        _insert([{"Task": "A"}], _table(write_disposition="replace"))
    assert smartsheet_client.instances == []


def test_case_insensitive_column_match(smartsheet_client):
    smartsheet_client.sheet = _sheet(_column(11, "Task", "TEXT_NUMBER"))
    _insert([{"task": "A"}], _table())
    _, rows = smartsheet_client.instances[-1].Sheets.add_calls[0]
    assert {cell.column_id: cell.value for cell in rows[0].cells} == {11: "A"}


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

    with pytest.raises(
        ValidationError, match="cannot load with a merge write disposition"
    ):
        run_ingest(
            source_uri=f"sqlite:///{source_db}",
            source_table="main.people",
            dest_uri=DEST_URI,
            dest_table="123",
            incremental_strategy="merge",
            dry_run=True,
        )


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
