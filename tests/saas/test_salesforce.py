"""Salesforce source: rewritten dlt source tables, intervals and custom objects."""

import io
import json
from datetime import datetime, timezone
from urllib.parse import urlparse

import duckdb
import pytest
import requests
from requests.adapters import HTTPAdapter

from omniload import run_ingest
from omniload.error import MissingValueError, UnsupportedResourceError
from omniload.source.salesforce.api import SalesforceSource

URI = "salesforce://?username=user&password=pass&token=token&domain=test"

FIELDS = [
    {"name": "Id", "type": "id", "nillable": False},
    {"name": "Name", "type": "string", "nillable": True},
    {"name": "SystemModstamp", "type": "datetime", "nillable": False},
    {"name": "IsDeleted", "type": "boolean", "nillable": False},
]
CSV = (
    '"Id","Name","SystemModstamp","IsDeleted"\n'
    '"001","Acme","2024-01-15T10:30:00.000Z","false"\n'
)


def _response(request, body=None, content=None, status=200, headers=None):
    response = requests.Response()
    response.status_code = status
    response.url = request.url
    response.request = request
    if headers:
        response.headers.update(headers)
    if content is not None:
        response._content = content
    elif isinstance(body, (dict, list)):
        response._content = json.dumps(body).encode()
    else:
        response._content = b""
    response.raw = io.BytesIO(response._content)
    return response


class FakeSalesforce:
    """Answers the Salesforce login, describe and Bulk API 2.0 endpoints."""

    def __init__(self, csv=CSV):
        self.csv = csv.encode()
        self.calls = []
        self.queries = []

    def send(self, request, **_kwargs):
        url = urlparse(request.url)
        path = url.path
        self.calls.append((request.method, request.url))
        if path.startswith("/services/Soap/u/"):
            assert url.hostname == "test.salesforce.com", url.hostname
            xml = (
                "<Envelope><Body><loginResponse><result>"
                "<sessionId>00Dsession</sessionId>"
                "<serverUrl>https://test.my.salesforce.com/services/Soap/u/59.0/00D"
                "</serverUrl></result></loginResponse></Body></Envelope>"
            ).encode()
            return _response(request, content=xml, headers={"Content-Type": "text/xml"})
        if path.endswith("/describe"):
            sobject = path.split("/")[-2]
            return _response(request, {"name": sobject, "fields": FIELDS})
        if path.endswith("/jobs/query") and request.method == "POST":
            body = json.loads(request.body)
            self.queries.append(body["query"])
            return _response(request, {"id": "JOB", "state": "UploadComplete"})
        if path.endswith("/jobs/query/JOB") and request.method == "GET":
            rows = max(len(self.csv.splitlines()) - 1, 0)
            return _response(
                request,
                {
                    "id": "JOB",
                    "state": "JobComplete",
                    "numberRecordsProcessed": rows,
                },
            )
        if path.endswith("/jobs/query/JOB/resultPages"):
            return _response(
                request,
                {
                    "done": True,
                    "resultChunks": [{"resultLink": "/jobs/query/JOB/results"}],
                },
            )
        if path.endswith("/jobs/query/JOB/results"):
            rows = max(len(self.csv.splitlines()) - 1, 0)
            return _response(
                request,
                content=self.csv,
                headers={
                    "Content-Type": "text/csv",
                    "Sforce-NumberOfRecords": str(rows),
                    "Sforce-Locator": "null",
                },
            )
        raise AssertionError((request.method, request.url))


@pytest.fixture
def salesforce(monkeypatch):
    fake = FakeSalesforce()
    monkeypatch.setattr(
        HTTPAdapter,
        "send",
        lambda _self, request, **kwargs: fake.send(request, **kwargs),
    )
    return fake


def test_salesforce_dry_run_does_not_call_api(monkeypatch):
    def fail(*args, **kwargs):
        raise AssertionError("API called during dry run")

    monkeypatch.setattr(HTTPAdapter, "send", fail)
    for table in ("account", "custom:Invoice__c"):
        run_ingest(
            source_uri=URI,
            source_table=table,
            dest_uri="duckdb:///:memory:",
            dest_table="main.target",
            progress="log",
            dry_run=True,
        )


def test_salesforce_tables_and_credentials(salesforce):
    for table in ("user", "user_role", "product", "pricebook", "account"):
        source = SalesforceSource().dlt_source(URI, table)
        assert table in source.selected_resources

    assert SalesforceSource().dlt_source(URI, "custom:Invoice__c").name == "custom"
    assert salesforce.queries == []
    with pytest.raises(UnsupportedResourceError, match="'sf_user'"):
        SalesforceSource().dlt_source(URI, "sf_user")
    with pytest.raises(MissingValueError, match="domain is required"):
        SalesforceSource().dlt_source(
            "salesforce://?username=user&password=pass&token=token", "account"
        )


def test_salesforce_user_role_replaces_its_table(salesforce, tmp_path):
    database = tmp_path / "salesforce_user_role.duckdb"
    run_ingest(
        source_uri=URI,
        source_table="user_role",
        dest_uri=f"duckdb:///{database}",
        dest_table="main.user_role",
        progress="log",
    )
    assert " FROM UserRole" in salesforce.queries[-1]
    assert " WHERE " not in salesforce.queries[-1]


def test_salesforce_account_honours_interval(salesforce, tmp_path):
    database = tmp_path / "salesforce.duckdb"
    run_ingest(
        source_uri=URI,
        source_table="account",
        dest_uri=f"duckdb:///{database}",
        dest_table="main.account",
        progress="log",
        interval_start=datetime(2024, 1, 1, tzinfo=timezone.utc),
        interval_end=datetime(2024, 2, 1, tzinfo=timezone.utc),
    )

    assert any(
        url.startswith("https://test.salesforce.com/services/Soap/u/")
        for _, url in salesforce.calls
    )
    assert salesforce.queries[-1] == (
        "SELECT Id, Name, SystemModstamp, IsDeleted FROM Account WHERE "
        "SystemModstamp >= 2024-01-01T00:00:00.000Z AND "
        "SystemModstamp < 2024-02-01T00:00:00.000Z"
    )
    with duckdb.connect(str(database)) as connection:
        rows = connection.execute("SELECT id, name FROM main.account").fetchall()
    assert rows == [("001", "Acme")]


def test_salesforce_interval_end_without_start(salesforce, tmp_path):
    database = tmp_path / "salesforce_end.duckdb"
    run_ingest(
        source_uri=URI,
        source_table="account",
        dest_uri=f"duckdb:///{database}",
        dest_table="main.account",
        progress="log",
        # The CLI parses a bare date into a naive datetime.
        interval_end=datetime(2024, 2, 1),
    )
    assert "SystemModstamp >= 1970-01-01T00:00:00.000Z" in salesforce.queries[-1]
    assert "SystemModstamp < 2024-02-01T00:00:00.000Z" in salesforce.queries[-1]


def test_salesforce_interval_accepts_naive_start_and_end(salesforce, tmp_path):
    database = tmp_path / "salesforce_naive.duckdb"
    run_ingest(
        source_uri=URI,
        source_table="account",
        dest_uri=f"duckdb:///{database}",
        dest_table="main.account",
        progress="log",
        interval_start=datetime(2024, 1, 1),
        interval_end=datetime(2024, 2, 1),
    )
    assert "SystemModstamp >= 2024-01-01T00:00:00.000Z" in salesforce.queries[-1]
    assert "SystemModstamp < 2024-02-01T00:00:00.000Z" in salesforce.queries[-1]


def test_salesforce_custom_object(salesforce, tmp_path):
    salesforce.csv = b'"Id","Name","SystemModstamp","IsDeleted"\n'
    database = tmp_path / "salesforce_custom.duckdb"
    run_ingest(
        source_uri=URI,
        source_table="custom:Invoice__c",
        dest_uri=f"duckdb:///{database}",
        dest_table="main.invoice",
        progress="log",
    )
    assert any("/sobjects/Invoice__c/describe" in url for _, url in salesforce.calls)
    assert " FROM Invoice__c" in salesforce.queries[-1]


def test_salesforce_rejects_incremental_key():
    with pytest.raises(ValueError, match="takes care of incrementality"):
        SalesforceSource().dlt_source(URI, "account", incremental_key="Id")
