"""A second load brings the rows at the newest cursor value up to date.

These sources give new numbers for a day or a point in time that is already loaded,
while its date or time, the incremental cursor, stays the same.
"""

import json
import re
from dataclasses import dataclass, field
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse

import duckdb
import pendulum
import pytest
import requests
from requests.adapters import HTTPAdapter

from omniload import run_ingest
from omniload.source.google_ads.api import GoogleAdsSource
from omniload.util.time import ensure_datetime_utc

TODAY, NEWEST, OLDER = (
    pendulum.now("UTC").subtract(days=days).to_date_string() for days in (0, 1, 3)
)

# Day to the numbers per name.
FIRST = {OLDER: {"a": 1, "b": 2}, NEWEST: {"a": 1, "b": 2}}
SECOND = {OLDER: {"a": 1, "b": 2}, NEWEST: {"a": 9, "b": 2, "c": 3}, TODAY: {"a": 5}}


@dataclass
class FakeAPI:
    """The four APIs. They return the rows from the requested day on."""

    numbers: dict[str, dict[str, int]] = field(default_factory=dict)
    # The first day requested in the last load.
    requested: str | None = None

    def between(self, start: str, end: str) -> dict[str, dict[str, int]]:
        self.requested = start[:10]
        return {
            day: numbers
            for day, numbers in self.numbers.items()
            if start[:10] <= day <= end[:10]
        }

    def send(self, request, **_kwargs) -> requests.Response:
        """Stand in for `HTTPAdapter.send`, so no request leaves the test."""
        url = urlparse(request.url)
        if url.hostname == "api.frankfurter.dev":
            content = self.frankfurter(url.path.rsplit("/", 1)[1])
        elif url.hostname == "pulse.internetsociety.org":
            content = self.isoc_pulse(parse_qs(url.query))
        else:
            raise requests.ConnectionError(f"No network in this test: {url.hostname}")
        response = requests.Response()
        response.status_code = 200
        response.url = request.url
        response.request = request
        response._content = json.dumps(content).encode()
        return response

    def frankfurter(self, path: str) -> dict:
        if path == "currencies":
            return {"EUR": "Euro"}
        return {"base": "EUR", "rates": self.between(*path.split(".."))}

    def isoc_pulse(self, params: dict[str, list[str]]) -> dict:
        """Return one row per day, the one of the name `a`."""
        days = self.between(params["start_date"][0], params.get("end_date", [TODAY])[0])
        return {"data": [{"date": day, "value": row["a"]} for day, row in days.items()]}

    def get_service(self, _name: str) -> "FakeAPI":
        """Stand in for the client of Google Ads, and for its service."""
        return self

    def search_stream(self, customer_id: str, query: str) -> list[SimpleNamespace]:
        days = self.between(*re.findall(r"'(\d{4}-\d\d-\d\d)'", query))
        rows = [
            {
                "campaign": {"name": name},
                "segments": {"date": day},
                "metrics": {"clicks": number},
            }
            for day, numbers in days.items()
            for name, number in numbers.items()
        ]
        return [SimpleNamespace(results=rows)]

    def query_api(self) -> "FakeAPI":
        """Stand in for the client of InfluxDB, and for its query API."""
        return self

    def query_stream(self, query: str) -> list[SimpleNamespace]:
        bounds = re.findall(r"(?:start|stop): ([^,)]+)", query)
        days = self.between(
            *(ensure_datetime_utc(bound).isoformat() for bound in bounds)
        )
        return [
            SimpleNamespace(
                values={"_time": pendulum.parse(day), "host": name, "_value": number}
            )
            for day, numbers in days.items()
            for name, number in numbers.items()
        ]


@dataclass
class Table:
    """A source table, and its columns of the day, the name, and the number."""

    uri: str
    name: str
    columns: str
    options: dict = field(default_factory=dict)
    names: str = "abc"

    def rows(self, numbers: dict[str, dict[str, int]]) -> list[tuple]:
        """Return the rows expected in the destination."""
        return sorted(
            (day, name, number)
            for day, row in numbers.items()
            for name, number in row.items()
            if name in self.names
        )


def google_ads(strategy: str | None) -> Table:
    return Table(
        "googleads://1?dev_token=token",
        "daily:campaign:campaign.name:clicks",
        "segments_date, campaign_name, metrics_clicks",
        {"incremental_strategy": strategy},
    )


ISOC_PULSE = Table("isoc-pulse://?token=token", "https", "date, 'a', value", names="a")
FRANKFURTER = Table(
    "frankfurter://?base=EUR", "exchange_rates", "date, currency_code, rate"
)
INFLUXDB = Table(
    "influxdb://localhost?token=token&org=org&bucket=bucket",
    "cpu",
    "time, host, value",
    {"primary_key": ["time", "host"]},
)
INFLUXDB_APPEND = Table(INFLUXDB.uri, INFLUXDB.name, INFLUXDB.columns)

MERGED = [
    pytest.param(google_ads("merge"), id="google_ads-merge"),
    pytest.param(google_ads("delete+insert"), id="google_ads-delete+insert"),
    pytest.param(google_ads("upsert"), id="google_ads-upsert"),
    pytest.param(google_ads("none"), id="google_ads-none"),
    pytest.param(ISOC_PULSE, id="isoc_pulse"),
    pytest.param(FRANKFURTER, id="frankfurter"),
    pytest.param(INFLUXDB, id="influxdb-primary_key"),
]


@pytest.fixture
def api(monkeypatch) -> FakeAPI:
    fake = FakeAPI()
    monkeypatch.setattr(HTTPAdapter, "send", fake.send)
    monkeypatch.setattr(GoogleAdsSource, "init_client", lambda *_: fake)
    monkeypatch.setattr("omniload.source.google_ads.adapter.to_dict", lambda row: row)
    monkeypatch.setattr(
        "omniload.source.influxdb.client.InfluxDBClient", lambda **_: fake
    )
    return fake


@pytest.fixture
def load(api, bucket, tmp_path):
    """Return a function that loads a table and returns the rows in the destination."""

    def run(table: Table, numbers, to_bucket: bool = False, **options) -> list[tuple]:
        api.numbers = numbers
        database = tmp_path / "destination.duckdb"
        run_ingest(
            source_uri=table.uri,
            source_table=table.name,
            dest_uri="s3://?access_key_id=key&secret_access_key=secret"
            if to_bucket
            else f"duckdb:///{database}",
            dest_table="bucket/numbers" if to_bucket else "bucket.numbers",
            pipelines_dir=str(tmp_path / "pipelines"),
            **{"interval_start": pendulum.parse(OLDER), **table.options, **options},
        )
        loaded = (
            f"read_parquet('{bucket}/**/numbers/*')" if to_bucket else "bucket.numbers"
        )
        with duckdb.connect(":memory:" if to_bucket else str(database)) as connection:
            connection.execute("SET TimeZone = 'UTC'")
            rows = connection.execute(
                f"SELECT {table.columns} FROM {loaded}"  # noqa: S608
            ).fetchall()
        # Frankfurter adds a row for the base currency itself.
        return sorted(
            (str(day)[:10], name, number) for day, name, number in rows if name != "EUR"
        )

    return run


@pytest.mark.parametrize("table", MERGED)
def test_second_load_updates_the_newest_rows(api, load, table):
    """A changed row is updated, an unchanged one stays, and a new one is added."""
    assert load(table, FIRST) == table.rows(FIRST)

    assert load(table, SECOND) == table.rows(SECOND)
    assert api.requested == NEWEST

    assert load(table, SECOND) == table.rows(SECOND)
    assert api.requested == TODAY


@pytest.mark.parametrize("table", MERGED)
def test_newest_rows_are_updated_after_a_load_that_recorded_them(load, table):
    """Loads of v0.28.0 stored which rows they had seen, as limited loads still do."""
    load(table, FIRST, yield_limit=100)

    assert load(table, SECOND) == table.rows(SECOND)


@pytest.mark.parametrize(
    "table, to_bucket",
    [
        pytest.param(google_ads("append"), False, id="google_ads-append"),
        pytest.param(google_ads("append"), True, id="google_ads-append-bucket"),
        pytest.param(ISOC_PULSE, True, id="isoc_pulse-bucket"),
        pytest.param(FRANKFURTER, True, id="frankfurter-bucket"),
        pytest.param(INFLUXDB_APPEND, False, id="influxdb"),
        pytest.param(INFLUXDB_APPEND, True, id="influxdb-bucket"),
        pytest.param(INFLUXDB, True, id="influxdb-primary_key-bucket"),
    ],
)
def test_newest_rows_are_not_repeated_where_rows_are_appended(load, table, to_bucket):
    """Nothing replaces the rows loaded before, so rows dlt has seen stay out."""
    more = {**FIRST, TODAY: {"a": 5}}

    for numbers in (FIRST, FIRST, more, more):
        assert load(table, numbers, to_bucket) == table.rows(numbers)


def test_google_ads_replaces_the_table_by_default(api, load):
    """Each load requests all days again, and no row it has seen is left out."""
    table = google_ads(None)

    for numbers in (FIRST, FIRST, SECOND):
        assert load(table, numbers) == table.rows(numbers)
        assert api.requested == OLDER


def test_google_ads_appends_to_a_replaced_table(load):
    """The first load of a table can use the default strategy, which replaces it."""
    load(google_ads(None), FIRST)

    table = google_ads("append")
    assert load(table, FIRST) == table.rows(FIRST)


@pytest.mark.parametrize("table", [google_ads("merge"), FRANKFURTER, INFLUXDB])
def test_loads_with_a_yield_limit_advance(load, table):
    """The rows at the newest cursor value do not use up the limit of the next load."""
    for _ in range(3):
        rows = load(table, FIRST, yield_limit=2)

    assert rows == table.rows(FIRST)


@pytest.mark.parametrize("table", MERGED)
def test_interval_replaces_its_rows(api, load, table):
    """An interval load does not depend on the newest row loaded before."""
    changed = {OLDER: {"a": 7, "b": 2}, NEWEST: {"a": 9, "b": 2}}
    load(table, FIRST)

    # InfluxDB does not include the end of a range.
    rows = load(table, changed, interval_end=pendulum.parse(TODAY))

    assert rows == table.rows(changed)
    assert api.requested == OLDER
