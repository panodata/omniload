"""Daily reports: a second load brings the newest day up to date.

The numbers of a day change until the day is over, or longer, while its date, the
incremental cursor, stays the same.
"""

import json
from urllib.parse import parse_qs, urlparse

import duckdb
import pendulum
import pytest
import requests
from facebook_business.adobjects.adsinsights import AdsInsights
from requests.adapters import HTTPAdapter

from omniload import run_ingest
from omniload.error import ValidationError
from omniload.source.appsflyer.adapter import DIMENSION_RESPONSE_MAPPING

# AppLovin MAX loads reports up to yesterday.
NEWEST = pendulum.now("UTC").subtract(days=1).to_date_string()


class FakeReports:
    """The report APIs, each with one row per name on the newest day."""

    def __init__(self, directory):
        self.report = directory / "report.csv"
        self.clicks: dict[str, int] = {}

    def send(self, request, **_kwargs) -> requests.Response:
        """Stand in for `HTTPAdapter.send`, so no request leaves the test."""
        url = urlparse(request.url)
        params = {key: value[0] for key, value in parse_qs(url.query).items()}
        reply = {
            "api.anthropic.com": self.anthropic,
            "hq1.appsflyer.com": self.appsflyer,
            "r.applovin.com": self.applovin_max,
        }[url.hostname]
        content = reply(params)
        response = requests.Response()
        response.status_code = 200 if content is not None else 404
        response.url = request.url
        response.request = request
        # AppLovin MAX answers so for a platform the app is not set up for.
        response._content = json.dumps(
            content or "No Mediation App Id found for platform"
        ).encode()
        return response

    def anthropic(self, params: dict[str, str]) -> dict:
        records = [
            {
                "date": f"{NEWEST}T00:00:00Z",
                "actor": {"type": "user_actor", "email_address": name},
                "terminal_type": "vscode",
                "core_metrics": {"num_sessions": clicks},
            }
            for name, clicks in self.clicks.items()
            if params["starting_at"] == NEWEST
        ]
        return {"data": records, "has_more": False}

    def appsflyer(self, params: dict[str, str]) -> list[dict]:
        dimensions = {
            DIMENSION_RESPONSE_MAPPING.get(name, name): "x"
            for name in params["groupings"].split(",")
        }
        metrics = dict.fromkeys(params["kpis"].split(","), 0)
        return [
            dimensions
            | metrics
            | {"campaign": name, "install_time": NEWEST, "clicks": clicks}
            for name, clicks in self.clicks.items()
        ]

    def applovin_max(self, params: dict[str, str]) -> dict | None:
        """Point to a report on disk, where pandas reads it from."""
        if (params["date"], params["platform"]) != (NEWEST, "ios"):
            return None
        rows = [f"{NEWEST} 10:00:00,{name},{n}" for name, n in self.clicks.items()]
        self.report.write_text("\n".join(["Date,Name,Clicks", *rows]) + "\n")
        return {"ad_revenue_report_url": str(self.report)}

    def get_insights(self, params: dict, is_async: bool) -> "FakeReports":
        """Stand in for a Facebook ad account, and for the job of a report."""
        self.since = params["time_ranges"][0]["since"]
        return self

    def get_result(self) -> list[AdsInsights]:
        reports = []
        for name, clicks in self.clicks.items() if self.since == NEWEST else ():
            report = AdsInsights()
            report.set_data({"date_start": NEWEST, "ad_id": name, "clicks": clicks})
            reports.append(report)
        return reports


# Source URI, source table, and the columns of the name and the clicks.
MERGED_BY_PRIMARY_KEY = [
    ("anthropic://?api_key=key", "claude_code_usage", "actor_id", "num_sessions"),
    ("appsflyer://?api_key=key", "custom:c:clicks", "campaign", "clicks"),
]
MERGED_BY_DAY = [
    ("applovinmax://?api_key=key", "user_ad_revenue:app", "name", "clicks"),
    ("appsflyer://?api_key=key", "campaigns", "campaign", "clicks"),
    ("appsflyer://?api_key=key", "creatives", "campaign", "clicks"),
    (
        "facebookads://?access_token=token&account_id=1",
        "facebook_insights",
        "ad_id",
        "clicks",
    ),
]


@pytest.fixture
def reports(monkeypatch, tmp_path) -> FakeReports:
    fake = FakeReports(tmp_path)
    monkeypatch.setattr(HTTPAdapter, "send", fake.send)
    facebook_ads = "omniload.source.facebook_ads.adapter"
    monkeypatch.setattr(f"{facebook_ads}.get_ads_account", lambda *_: fake)
    monkeypatch.setattr(f"{facebook_ads}.execute_job", lambda job, **_: job)
    return fake


@pytest.mark.parametrize(
    "uri, table, name, clicks", [*MERGED_BY_PRIMARY_KEY, *MERGED_BY_DAY]
)
def test_second_load_updates_the_newest_day(
    reports, tmp_path, uri, table, name, clicks
):
    """A changed row is updated, and an unchanged row stays."""
    database = tmp_path / "destination.duckdb"

    for numbers in ({"changed": 1, "same": 2}, {"changed": 9, "same": 2}):
        reports.clicks = numbers
        run_ingest(
            source_uri=uri,
            source_table=table,
            dest_uri=f"duckdb:///{database}",
            dest_table="reports.daily",
            interval_start=pendulum.parse(NEWEST),
        )
        with duckdb.connect(str(database)) as connection:
            rows = connection.execute(
                f"SELECT {name}, {clicks} FROM reports.daily ORDER BY ALL"  # noqa: S608
            ).fetchall()
        assert rows == list(numbers.items())


@pytest.mark.parametrize("uri, table, name, clicks", MERGED_BY_PRIMARY_KEY)
def test_second_load_does_not_repeat_the_newest_day_in_a_bucket(
    reports, bucket, tmp_path, uri, table, name, clicks
):
    """dlt appends to files in a bucket, so rows it has seen must not load again."""
    reports.clicks = {"one": 1, "two": 2}

    for _ in range(2):
        run_ingest(
            source_uri=uri,
            source_table=table,
            dest_uri="s3://?access_key_id=key&secret_access_key=secret",
            dest_table="bucket/daily",
            interval_start=pendulum.parse(NEWEST),
            pipelines_dir=str(tmp_path / "pipelines"),
        )
        rows = duckdb.execute(
            f"SELECT {name}, {clicks} FROM read_parquet('{bucket}/**/daily/*') ORDER BY ALL"  # noqa: S608
        ).fetchall()
        assert rows == list(reports.clicks.items())


@pytest.mark.parametrize("uri, table, _name, _clicks", MERGED_BY_DAY)
def test_bucket_refuses_a_table_merged_by_day(
    reports, bucket, tmp_path, uri, table, _name, _clicks
):
    """dlt cannot replace a day in the files of a bucket."""
    reports.clicks = {"one": 1}

    with pytest.raises(ValidationError, match="has no merge strategy for this table"):
        run_ingest(
            source_uri=uri,
            source_table=table,
            dest_uri="s3://?access_key_id=key&secret_access_key=secret",
            dest_table="bucket/daily",
            interval_start=pendulum.parse(NEWEST),
            pipelines_dir=str(tmp_path / "pipelines"),
        )
    assert not bucket.exists()


@pytest.mark.parametrize(
    "primary_key, expected",
    [
        # The key of the table.
        (None, [("one", 1), ("two", 2)]),
        # The key of the load. It includes the number, so a changed row is a new one.
        (["actor_id", "num_sessions"], [("one", 1), ("one", 9), ("two", 2)]),
    ],
)
def test_primary_key_identifies_seen_rows_in_a_bucket(
    reports, bucket, tmp_path, primary_key, expected
):
    """A row with a known key is not added again, also when its numbers changed."""
    for reports.clicks in ({"one": 1}, {"one": 9, "two": 2}):
        run_ingest(
            source_uri="anthropic://?api_key=key",
            source_table="claude_code_usage",
            dest_uri="s3://?access_key_id=key&secret_access_key=secret",
            dest_table="bucket/daily",
            interval_start=pendulum.parse(NEWEST),
            primary_key=primary_key,
            pipelines_dir=str(tmp_path / "pipelines"),
        )

    rows = duckdb.execute(
        f"SELECT actor_id, num_sessions FROM read_parquet('{bucket}/**/daily/*') ORDER BY ALL"  # noqa: S608
    ).fetchall()
    assert rows == expected


def test_loads_with_a_yield_limit_advance(reports, tmp_path):
    """The row loaded last does not use up the limit of the next load."""
    database = tmp_path / "destination.duckdb"
    reports.clicks = {"one": 1, "two": 2}

    for expected in (["one"], ["one", "two"]):
        run_ingest(
            source_uri="anthropic://?api_key=key",
            source_table="claude_code_usage",
            dest_uri=f"duckdb:///{database}",
            dest_table="reports.daily",
            interval_start=pendulum.parse(NEWEST),
            yield_limit=1,
        )
        with duckdb.connect(str(database)) as connection:
            rows = connection.execute("SELECT actor_id FROM reports.daily ORDER BY ALL")
            assert [row[0] for row in rows.fetchall()] == expected
