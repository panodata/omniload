"""Indeed source: what a second load does to the days the first one has loaded."""

import csv
import io
import json
from dataclasses import dataclass, field
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse

import dlt
import duckdb
import pendulum
import polars as pl
import pytest
import requests
from dlt.pipeline.exceptions import PipelineStepFailed
from requests.adapters import HTTPAdapter

from omniload import run_ingest
from omniload.error import ValidationError
from omniload.source.indeed.api import IndeedSource
from omniload.target.mongodb import MongoDBDestination

INDEED_URI = "indeed://?client_id=id&client_secret=secret&employer_id=1"
TODAY, NEWEST, OLDER, OLDEST = (
    pendulum.now("UTC").subtract(days=days).to_date_string() for days in (0, 1, 2, 5)
)


def destination_uri(scheme: str, directory: Path) -> str:
    """Return the URI of a destination. Only Delta Lake is loaded into."""
    return {
        "s3": "s3://?access_key_id=key&secret_access_key=secret",
        "file+delta": (directory / "lake").as_uri().replace("file:", "file+delta:"),
        "mongodb": "mongodb://localhost",
    }[scheme]


@dataclass
class FakeIndeed:
    """The Indeed Ads API for one employer. Only active campaigns are listed."""

    # Campaign ID to its clicks per day.
    stats: dict[str, dict[str, int]] = field(default_factory=dict)
    # Day to the clicks per job in the traffic report.
    traffic: dict[str, dict[str, int]] = field(default_factory=dict)
    # Campaign ID whose statistics fail to load.
    failing: str | None = None
    # Campaign ID to the first day requested in the last load.
    requested: dict[str, str] = field(default_factory=dict)

    def send(self, request, **_kwargs) -> requests.Response:
        """Stand in for `HTTPAdapter.send`, so no request leaves the test."""
        url = urlparse(request.url)
        if url.hostname != "apis.indeed.com":
            raise requests.ConnectionError(f"No network in this test: {url.hostname}")

        params = {key: value[0] for key, value in parse_qs(url.query).items()}
        status, content = self.reply(url.path.removeprefix("/ads/v1"), params)
        response = requests.Response()
        response.status_code = status
        response.url = request.url
        response.request = request
        if isinstance(content, str):
            response.headers["Content-Type"] = "text/csv"
            response._content = content.encode()
        else:
            response._content = json.dumps(content).encode()
        return response

    def reply(self, path: str, params: dict[str, str]) -> tuple[int, dict | str]:
        match path.strip("/").split("/"):
            case ["oauth", "v2", "tokens"]:
                return 200, {"access_token": "token"}
            case ["campaigns"]:
                return 200, {"data": {"Campaigns": [{"Id": id_} for id_ in self.stats]}}
            case ["campaigns", self.failing, "stats"]:
                return 500, {}
            case ["campaigns", campaign, "stats"]:
                start, end = params["startDate"], params["endDate"]
                self.requested[campaign] = start
                entries = [
                    {"Date": day, "Clicks": clicks}
                    for day, clicks in self.stats[campaign].items()
                    if start <= day <= end
                ]
                return 200, {"data": {"entries": entries}}
            case ["stats"]:
                location = f"/v1/reports/{params['startDate']}"
                return 202, {"data": {"location": location}}
            case ["reports", day]:
                report = io.StringIO()
                writer = csv.writer(report)
                writer.writerow(["job", "clicks"])
                writer.writerows(self.traffic.get(day, {}).items())
                return 200, report.getvalue()
        raise AssertionError(f"Unexpected request: {path}")


@pytest.fixture
def rows(tmp_path):
    """Return the rows of an Indeed table in the destination."""
    columns = {
        "campaign_stats": "campaign_id, date, clicks",
        "traffic_stats": "job, date, clicks::BIGINT",
    }

    def read(table: str) -> list[tuple]:
        with duckdb.connect(str(tmp_path / "destination.duckdb")) as connection:
            return connection.execute(
                f"SELECT {columns[table]} FROM indeed.{table} ORDER BY ALL"  # noqa: S608
            ).fetchall()

    return read


@pytest.fixture
def load(monkeypatch, tmp_path, rows):
    """Load an Indeed table into DuckDB and return the rows in the destination."""
    monkeypatch.setattr(
        "omniload.source.indeed.helpers.time", SimpleNamespace(sleep=lambda _: None)
    )

    def run(indeed: FakeIndeed, table: str, **options) -> list[tuple]:
        monkeypatch.setattr(HTTPAdapter, "send", indeed.send)
        indeed.requested.clear()
        run_ingest(
            source_uri=INDEED_URI,
            source_table=table,
            dest_uri=f"duckdb:///{tmp_path / 'destination.duckdb'}",
            dest_table=f"indeed.{table}",
            **options,
        )
        return rows(table)

    return run


@pytest.mark.parametrize(
    "strategy", [None, "append", "replace", "merge", "delete+insert"]
)
def test_campaign_stats_refreshes_the_newest_day(load, strategy):
    """Changed numbers and a new campaign load, and no row is lost or loaded twice."""
    options = {"incremental_strategy": strategy} if strategy else {}
    indeed = FakeIndeed(
        stats={"a": {OLDER: 5, NEWEST: 1}, "b": {OLDER: 6, NEWEST: 2}},
    )
    load(indeed, "campaign_stats", **options)

    indeed.stats["a"] = {OLDER: 5, NEWEST: 9, TODAY: 3}
    indeed.stats["c"] = {NEWEST: 4}
    assert load(indeed, "campaign_stats", **options) == [
        ("a", OLDER, 5),
        ("a", NEWEST, 9),
        ("a", TODAY, 3),
        ("b", OLDER, 6),
        ("b", NEWEST, 2),
        ("c", NEWEST, 4),
    ]


def test_campaign_stats_starts_every_campaign_at_the_same_day(load):
    """The rows of one campaign do not move the first day requested for the next."""
    indeed = FakeIndeed(stats={f"{number:02}": {NEWEST: 1} for number in range(20)})
    indeed.stats["old"] = {OLDEST: 7, NEWEST: 1}

    assert ("old", OLDEST, 7) in load(indeed, "campaign_stats")
    assert len(set(indeed.requested.values())) == 1

    for days in indeed.stats.values():
        days.update({NEWEST: 2, TODAY: 1})
    rows = load(indeed, "campaign_stats")
    assert set(indeed.requested.values()) == {NEWEST}
    assert [row for row in rows if row[1] == NEWEST] == [
        (campaign, NEWEST, 2) for campaign in sorted(indeed.stats)
    ]


def test_campaign_stats_requests_campaigns_in_parallel(load):
    """Each of two requests waits for the other one, which fails in sequence."""
    both = Barrier(2, timeout=10)

    class Waiting(FakeIndeed):
        def reply(self, path, params):
            if path.endswith("/stats") and path != "/stats":
                both.wait()
            return super().reply(path, params)

    indeed = Waiting(stats={"a": {NEWEST: 1}, "b": {NEWEST: 2}})
    assert load(indeed, "campaign_stats") == [("a", NEWEST, 1), ("b", NEWEST, 2)]


def test_campaign_stats_resumes_after_a_failed_request(load, rows):
    """A load with one failed campaign changes nothing, and the next one catches up."""
    campaigns = [f"{number:02}" for number in range(10)]
    indeed = FakeIndeed(stats={campaign: {NEWEST: 1} for campaign in campaigns})
    before = load(indeed, "campaign_stats")

    indeed.stats = {campaign: {NEWEST: 2, TODAY: 1} for campaign in campaigns}
    indeed.failing = campaigns[-1]
    with pytest.raises(PipelineStepFailed):
        load(indeed, "campaign_stats")
    assert rows("campaign_stats") == before

    indeed.failing = None
    assert load(indeed, "campaign_stats") == [
        row
        for campaign in campaigns
        for row in ((campaign, NEWEST, 2), (campaign, TODAY, 1))
    ]


def test_campaign_stats_refreshes_the_newest_day_in_a_custom_sink(
    monkeypatch, tmp_path
):
    """MongoDB declares no merge strategy to dlt, and merges by primary key itself."""
    loaded = []

    @dlt.destination(name="sink")
    def collect(items, _table):
        loaded.append([(item["campaignId"], item["Clicks"]) for item in items])

    indeed = FakeIndeed(stats={"a": {NEWEST: 1}})
    monkeypatch.setattr(HTTPAdapter, "send", indeed.send)
    monkeypatch.setattr(MongoDBDestination, "dlt_dest", lambda *_, **__: collect)
    for clicks in (1, 9):
        indeed.stats["a"][NEWEST] = clicks
        run_ingest(
            source_uri=INDEED_URI,
            source_table="campaign_stats",
            dest_uri="mongodb://localhost",
            dest_table="indeed.campaign_stats",
            pipelines_dir=str(tmp_path),
        )

    assert loaded == [[("a", 1)], [("a", 9)]]


def test_campaign_stats_refreshes_the_newest_day_in_delta_lake(monkeypatch, tmp_path):
    """Delta Lake ignores the merge key, which equals the primary key."""
    indeed = FakeIndeed(stats={"active": {NEWEST: 1}, "paused": {NEWEST: 2}})
    monkeypatch.setattr(HTTPAdapter, "send", indeed.send)

    for stats in (indeed.stats, {"active": {NEWEST: 9, TODAY: 3}}):
        indeed.stats = stats
        run_ingest(
            source_uri=INDEED_URI,
            source_table="campaign_stats",
            dest_uri=destination_uri("file+delta", tmp_path),
            dest_table="indeed.campaign_stats",
            pipelines_dir=str(tmp_path / "pipelines"),
        )

    table = pl.read_delta(str(tmp_path / "lake" / "indeed" / "campaign_stats"))
    assert sorted(table.select("campaign_id", "date", "clicks").rows()) == [
        ("active", NEWEST, 9),
        ("active", TODAY, 3),
        ("paused", NEWEST, 2),
    ]


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize(
    "scheme, table, options",
    [
        ("s3", "traffic_stats", {}),
        ("s3", "campaign_stats", {}),
        ("file+delta", "traffic_stats", {}),
        ("mongodb", "traffic_stats", {}),
        # The merge key no longer equals the primary key.
        ("file+delta", "campaign_stats", {"primary_key": ["campaignId"]}),
        ("mongodb", "campaign_stats", {"primary_key": ["campaignId"]}),
    ],
)
def test_merge_key_is_refused_where_it_is_ignored(
    monkeypatch, bucket, tmp_path, scheme, table, options, dry_run
):
    """Only a merge key equal to the primary key can be ignored, and not in a bucket."""
    monkeypatch.setattr(HTTPAdapter, "send", FakeIndeed().send)

    with pytest.raises(ValidationError, match="merge key declared by"):
        run_ingest(
            source_uri=INDEED_URI,
            source_table=table,
            dest_uri=destination_uri(scheme, tmp_path),
            dest_table="bucket/daily" if scheme == "s3" else "indeed.daily",
            interval_start=pendulum.parse(NEWEST),
            pipelines_dir=str(tmp_path / "pipelines"),
            dry_run=dry_run,
            **options,
        )


@pytest.mark.parametrize("scheme", ["file+delta", "mongodb"])
def test_dry_run_accepts_campaign_stats(tmp_path, scheme):
    """As a load does, where rows are replaced by primary key."""
    run_ingest(
        source_uri=INDEED_URI,
        source_table="campaign_stats",
        dest_uri=destination_uri(scheme, tmp_path),
        dest_table="indeed.daily",
        pipelines_dir=str(tmp_path / "pipelines"),
        dry_run=True,
    )


@pytest.mark.parametrize("stored_merge_key", ["Date", None])
def test_campaign_stats_keeps_the_last_day_of_a_paused_campaign(
    load, monkeypatch, stored_merge_key
):
    """Also in a table whose stored schema still merges on the day alone."""
    indeed = FakeIndeed(stats={"active": {NEWEST: 1}, "paused": {NEWEST: 2}})
    with monkeypatch.context() as patch:
        if stored_merge_key:
            dlt_source = IndeedSource.dlt_source

            def with_stored_merge_key(self, uri, table, **kwargs):
                source = dlt_source(self, uri, table, **kwargs)
                source.resources[table].apply_hints(merge_key=stored_merge_key)
                return source

            patch.setattr(IndeedSource, "dlt_source", with_stored_merge_key)
        load(indeed, "campaign_stats")

    indeed.stats = {"active": {NEWEST: 9, TODAY: 3}}
    assert load(indeed, "campaign_stats") == [
        ("active", NEWEST, 9),
        ("active", TODAY, 3),
        ("paused", NEWEST, 2),
    ]


def test_traffic_stats_replaces_the_newest_day(load):
    """Unchanged rows stay next to changed ones, and rows gone from the report go."""
    interval = {"interval_start": pendulum.parse(OLDER)}
    indeed = FakeIndeed(
        traffic={OLDER: {"a": 5}, NEWEST: {"changed": 1, "gone": 2, "same": 3}},
    )
    load(indeed, "traffic_stats", **interval)

    indeed.traffic[NEWEST] = {"changed": 9, "same": 3}
    assert load(indeed, "traffic_stats", **interval) == [
        ("a", OLDER, 5),
        ("changed", NEWEST, 9),
        ("same", NEWEST, 3),
    ]
