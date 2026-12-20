import os
from datetime import date, timedelta

import duckdb
import pytest

from omniload.source.snapchat_ads.helpers import (
    parse_stats_table,
    parse_timeseries_stats,
    parse_total_stats,
)
from tests.util import invoke_ingest_command


@pytest.mark.skipif(
    not all(
        [
            os.getenv("OMNILOAD_TEST_SNAPCHAT_REFRESH_TOKEN"),
            os.getenv("OMNILOAD_TEST_SNAPCHAT_CLIENT_ID"),
            os.getenv("OMNILOAD_TEST_SNAPCHAT_CLIENT_SECRET"),
            os.getenv("OMNILOAD_TEST_SNAPCHAT_ORGANIZATION_ID"),
        ]
    ),
    reason="Snapchat credentials not set in environment",
)
def test_snapchat_ads_merge_strategy(tmp_path):
    """Test that Snapchat Ads merge strategy correctly appends data with different breakdowns.

    This test verifies:
    1. First ingest without breakdown - adsquad_id and ad_id should be NULL
    2. Second ingest with ad breakdown - ad_id should be populated
    3. Both sets of records should exist in the table (append, not replace)
    """

    # Get Snapchat credentials from environment
    refresh_token = os.getenv("OMNILOAD_TEST_SNAPCHAT_REFRESH_TOKEN")
    client_id = os.getenv("OMNILOAD_TEST_SNAPCHAT_CLIENT_ID")
    client_secret = os.getenv("OMNILOAD_TEST_SNAPCHAT_CLIENT_SECRET")
    organization_id = os.getenv("OMNILOAD_TEST_SNAPCHAT_ORGANIZATION_ID")

    # Build source URI
    source_uri = (
        f"snapchatads://?refresh_token={refresh_token}"
        f"&client_id={client_id}"
        f"&client_secret={client_secret}"
        f"&organization_id={organization_id}"
    )

    # Create DuckDB database
    db_path = tmp_path / "test_snapchat_merge.duckdb"
    dest_uri = f"duckdb:///{db_path}"
    interval_end = date.today() - timedelta(days=1)
    interval_start = interval_end - timedelta(days=30)

    if True:
        # First ingest: campaigns_stats without breakdown
        # Expected: adsquad_id and ad_id should be NULL
        result1 = invoke_ingest_command(
            source_uri,
            "campaigns_stats:HOUR:impressions,spend",
            dest_uri,
            "snapchat_ads.campaigns_stats",
            interval_start=interval_start.isoformat(),
            interval_end=interval_end.isoformat(),
        )

        assert result1.exit_code == 0, f"First ingest failed: {result1.stdout}"

        # Check first ingest results
        conn = duckdb.connect(db_path)

        # First, check what columns exist
        columns = conn.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'snapchat_ads' AND table_name = 'campaigns_stats' "
            "ORDER BY ordinal_position"
        ).fetchall()
        column_names = [col[0] for col in columns]
        print(f"\n✓ Columns after first ingest: {column_names}")

        # Get total count
        result = conn.execute(
            "SELECT COUNT(*) FROM snapchat_ads.campaigns_stats"
        ).fetchone()
        assert result is not None, "Database result is empty"
        first_ingest_total = result[0]

        if first_ingest_total == 0:
            pytest.skip(
                f"No campaigns_stats data in {interval_start.isoformat()}..{interval_end.isoformat()}"
            )

        # Check if ad_id and adsquad_id columns exist
        has_ad_id = "ad_id" in column_names
        has_adsquad_id = "adsquad_id" in column_names

        if has_ad_id and has_adsquad_id:
            # Columns exist, check for NULL values
            result = conn.execute(
                "SELECT COUNT(CASE WHEN ad_id IS NULL THEN 1 END) as null_ad_ids, "
                "COUNT(CASE WHEN adsquad_id IS NULL THEN 1 END) as null_adsquad_ids "
                "FROM snapchat_ads.campaigns_stats"
            ).fetchone()
            assert result is not None, "Database result is empty"
            first_ingest_null_ad_ids = result[0]
            print(
                f"✓ First ingest: {first_ingest_total} records with NULL ad_id and adsquad_id"
            )
            assert first_ingest_null_ad_ids == first_ingest_total, (
                f"All ad_id values should be NULL in first ingest, got {first_ingest_null_ad_ids}/{first_ingest_total}"
            )
        else:
            print(
                f"⚠ First ingest: {first_ingest_total} records but missing columns - "
                f"ad_id: {has_ad_id}, adsquad_id: {has_adsquad_id}"
            )

        # Second ingest: campaigns_stats with ad breakdown
        # Expected: ad_id should be populated, data should be appended
        result2 = invoke_ingest_command(
            source_uri,
            "campaigns_stats:ad,HOUR:impressions,spend",
            dest_uri,
            "snapchat_ads.campaigns_stats",
            interval_start=interval_start.isoformat(),
            interval_end=interval_end.isoformat(),
        )

        assert result2.exit_code == 0, f"Second ingest failed: {result2.stdout}"

        # Check merge results
        result = conn.execute(
            "SELECT COUNT(*) as total, "
            "COUNT(CASE WHEN ad_id IS NULL THEN 1 END) as null_ad_ids, "
            "COUNT(CASE WHEN ad_id IS NOT NULL THEN 1 END) as non_null_ad_ids "
            "FROM snapchat_ads.campaigns_stats"
        ).fetchone()
        assert result is not None, "Database result is empty"
        total_records = result[0]
        null_ad_ids = result[1]
        non_null_ad_ids = result[2]

        print(
            f"✓ After second ingest: {total_records} total records "
            f"({null_ad_ids} with NULL ad_id, {non_null_ad_ids} with populated ad_id)"
        )

        # Verify merge strategy worked correctly
        assert total_records > first_ingest_total, (
            f"Second ingest should have appended data, not replaced. Got {total_records} total vs {first_ingest_total} first"
        )

        # If ad_id column existed in first ingest, verify NULL records remain
        if has_ad_id:
            assert null_ad_ids == first_ingest_total, (
                f"NULL ad_id records should remain from first ingest. Got {null_ad_ids} NULL vs {first_ingest_total} first ingest"
            )

        assert non_null_ad_ids > 0, (
            "Should have records with populated ad_id from second ingest"
        )

        # Verify primary key structure - get all columns first
        all_columns = conn.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'snapchat_ads' AND table_name = 'campaigns_stats' "
            "ORDER BY ordinal_position"
        ).fetchall()
        all_column_names = [col[0] for col in all_columns]

        # Select only columns that exist
        select_cols = []
        for col in ["campaign_id", "adsquad_id", "ad_id", "start_time", "end_time"]:
            if col in all_column_names:
                select_cols.append(col)

        assert select_cols, (
            "Expected at least one PK-like column in snapchat_ads.campaigns_stats, "
            f"found columns: {all_column_names}"
        )

        result = conn.execute(
            f"SELECT {', '.join(select_cols)} FROM snapchat_ads.campaigns_stats LIMIT 5"
        ).fetchall()

        print("✓ Sample records (showing PK columns):")
        for row in result:
            row_str = ", ".join(f"{col}={val}" for col, val in zip(select_cols, row))
            print(f"  {row_str}")

        conn.close()

        print("Merge strategy test passed!")
        print(
            f"   - First ingest created {first_ingest_total} records with NULL breakdown IDs"
        )
        print(
            f"   - Second ingest appended {non_null_ad_ids} records with ad breakdown"
        )
        print(f"   - Total: {total_records} records in table")


class TestParseStatsTable:
    """Test parse_stats_table function.

    Table format: <resource-name>:<dimension-like-values>:<metrics>
    """

    def test_with_breakdown(self):
        """Test stats table parsing with breakdown parameter."""
        result = parse_stats_table("campaigns_stats:campaign,DAY:impressions,spend")
        assert result.resource_name == "campaigns_stats"
        assert result.granularity == "DAY"
        assert result.breakdown == "campaign"
        assert result.fields == "impressions,spend"
        assert result.dimension is None
        assert result.pivot is None

    def test_without_breakdown(self):
        """Test stats table parsing without breakdown parameter."""
        result = parse_stats_table("campaigns_stats:DAY:impressions,swipes,spend")
        assert result.resource_name == "campaigns_stats"
        assert result.granularity == "DAY"
        assert result.fields == "impressions,swipes,spend"
        assert result.breakdown is None

    def test_lifetime_granularity(self):
        """Test stats table parsing with LIFETIME granularity."""
        result = parse_stats_table("ads_stats:ad,LIFETIME:impressions")
        assert result.resource_name == "ads_stats"
        assert result.granularity == "LIFETIME"
        assert result.breakdown == "ad"
        assert result.fields == "impressions"

    def test_missing_granularity(self):
        """Test that missing granularity raises ValueError."""
        with pytest.raises(ValueError, match="Granularity is required"):
            parse_stats_table("campaigns_stats:campaign:impressions,spend")

    def test_order_independent(self):
        """Test that dimension-like values can be in any order."""
        # DAY before breakdown
        result1 = parse_stats_table("campaigns_stats:DAY,campaign:impressions")
        assert result1.granularity == "DAY"
        assert result1.breakdown == "campaign"

        # breakdown before DAY
        result2 = parse_stats_table("campaigns_stats:campaign,DAY:impressions")
        assert result2.granularity == "DAY"
        assert result2.breakdown == "campaign"

    def test_with_dimension_and_pivot(self):
        """Test stats table parsing with dimension and pivot parameters."""
        result = parse_stats_table(
            "campaigns_stats:campaign,DAY,GEO,country:impressions"
        )
        assert result.resource_name == "campaigns_stats"
        assert result.granularity == "DAY"
        assert result.breakdown == "campaign"
        assert result.dimension == "GEO"
        assert result.pivot == "country"
        assert result.fields == "impressions"

    def test_default_fields(self):
        """Test that default fields are used when metrics section is omitted."""
        result = parse_stats_table("campaigns_stats:DAY")
        assert result.resource_name == "campaigns_stats"
        assert result.granularity == "DAY"
        assert result.fields == "impressions,spend"  # default

    def test_unknown_parameter_raises_error(self):
        """Test that unknown parameters raise ValueError."""
        with pytest.raises(ValueError, match="Unknown parameter 'invalid'"):
            parse_stats_table("campaigns_stats:DAY,invalid:impressions")


class TestParseTimeseriesStats:
    """Test parse_timeseries_stats function."""

    def test_without_breakdown(self):
        """Test parsing timeseries stats without breakdown."""
        api_response = {
            "timeseries_stats": [
                {
                    "sub_request_status": "SUCCESS",
                    "timeseries_stat": {
                        "id": "campaign-123",
                        "type": "CAMPAIGN",
                        "timeseries": [
                            {
                                "start_time": "2024-01-01T00:00:00.000Z",
                                "end_time": "2024-01-01T01:00:00.000Z",
                                "stats": {"impressions": 100, "spend": 50},
                            }
                        ],
                    },
                }
            ]
        }

        results = list(parse_timeseries_stats(api_response))
        assert len(results) == 1
        assert results[0]["campaign_id"] == "campaign-123"
        assert results[0]["adsquad_id"] is None
        assert results[0]["ad_id"] is None
        assert results[0]["impressions"] == 100
        assert results[0]["spend"] == 50

    def test_with_ad_breakdown(self):
        """Test parsing timeseries stats with ad breakdown."""
        api_response = {
            "timeseries_stats": [
                {
                    "sub_request_status": "SUCCESS",
                    "timeseries_stat": {
                        "id": "campaign-123",
                        "type": "CAMPAIGN",
                        "breakdown_stats": {
                            "ad": [
                                {
                                    "id": "ad-456",
                                    "timeseries": [
                                        {
                                            "start_time": "2024-01-01T00:00:00.000Z",
                                            "end_time": "2024-01-01T01:00:00.000Z",
                                            "stats": {"impressions": 50, "spend": 25},
                                        }
                                    ],
                                }
                            ]
                        },
                    },
                }
            ]
        }

        results = list(parse_timeseries_stats(api_response))
        assert len(results) == 1
        assert results[0]["campaign_id"] == "campaign-123"
        assert results[0]["ad_id"] == "ad-456"
        assert results[0]["adsquad_id"] is None
        assert results[0]["impressions"] == 50
        assert results[0]["spend"] == 25

    def test_with_adsquad_breakdown(self):
        """Test parsing timeseries stats with adsquad breakdown."""
        api_response = {
            "timeseries_stats": [
                {
                    "sub_request_status": "SUCCESS",
                    "timeseries_stat": {
                        "id": "campaign-123",
                        "type": "CAMPAIGN",
                        "breakdown_stats": {
                            "adsquad": [
                                {
                                    "id": "adsquad-789",
                                    "timeseries": [
                                        {
                                            "start_time": "2024-01-01T00:00:00.000Z",
                                            "end_time": "2024-01-01T01:00:00.000Z",
                                            "stats": {"impressions": 75, "spend": 30},
                                        }
                                    ],
                                }
                            ]
                        },
                    },
                }
            ]
        }

        results = list(parse_timeseries_stats(api_response))
        assert len(results) == 1
        assert results[0]["campaign_id"] == "campaign-123"
        assert results[0]["adsquad_id"] == "adsquad-789"
        assert results[0]["ad_id"] is None
        assert results[0]["impressions"] == 75


class TestParseTotalStats:
    """Test parse_total_stats function."""

    def test_without_breakdown(self):
        """Test parsing total stats without breakdown."""
        api_response = {
            "total_stats": [
                {
                    "sub_request_status": "SUCCESS",
                    "total_stat": {
                        "id": "campaign-123",
                        "type": "CAMPAIGN",
                        "start_time": "2024-01-01T00:00:00.000Z",
                        "end_time": "2024-01-31T23:59:59.999Z",
                        "stats": {"impressions": 1000, "spend": 500},
                    },
                }
            ]
        }

        results = list(parse_total_stats(api_response))
        assert len(results) == 1
        assert results[0]["campaign_id"] == "campaign-123"
        assert results[0]["adsquad_id"] is None
        assert results[0]["ad_id"] is None
        assert results[0]["impressions"] == 1000
        assert results[0]["spend"] == 500

    def test_with_ad_breakdown(self):
        """Test parsing total stats with ad breakdown."""
        api_response = {
            "total_stats": [
                {
                    "sub_request_status": "SUCCESS",
                    "total_stat": {
                        "id": "campaign-123",
                        "type": "CAMPAIGN",
                        "start_time": "2024-01-01T00:00:00.000Z",
                        "end_time": "2024-01-31T23:59:59.999Z",
                        "breakdown_stats": {
                            "ad": [
                                {
                                    "id": "ad-456",
                                    "stats": {"impressions": 500, "spend": 250},
                                }
                            ]
                        },
                    },
                }
            ]
        }

        results = list(parse_total_stats(api_response))
        assert len(results) == 1
        assert results[0]["campaign_id"] == "campaign-123"
        assert results[0]["ad_id"] == "ad-456"
        assert results[0]["adsquad_id"] is None
        assert results[0]["impressions"] == 500
        assert results[0]["spend"] == 250


class _FakeSnapchatResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class _FakeSnapchatClient:
    def __init__(self, handler):
        self.handler = handler
        self.calls = []

    def get(self, url, headers=None, params=None):
        self.calls.append((url, dict(params or {})))
        return _FakeSnapchatResponse(self.handler(url))


class _FakeSnapchatAPI:
    def get_headers(self):
        return {}


def _snapchat_pipeline(tmp_path):
    import dlt

    return dlt.pipeline(
        pipeline_name="snapchat_interval",
        destination=dlt.destinations.duckdb(str(tmp_path / "snapchat.duckdb")),
        pipelines_dir=str(tmp_path),
        dataset_name="data",
    )


def test_fetch_snapchat_data_paginates_without_limit(monkeypatch):
    from typing import Any, cast

    from omniload.source.snapchat_ads import helpers as snap_helpers

    pages = [
        {
            "request_status": "SUCCESS",
            "organizations": [
                {
                    "sub_request_status": "SUCCESS",
                    "organization": {
                        "id": "1",
                        "updated_at": "2024-01-01T00:00:00Z",
                    },
                }
            ],
            "paging": {"next_link": "https://example.test?cursor=next-page"},
        },
        {
            "request_status": "SUCCESS",
            "organizations": [
                {
                    "sub_request_status": "SUCCESS",
                    "organization": {
                        "id": "2",
                        "updated_at": "2024-02-15T00:00:00Z",
                    },
                }
            ],
        },
    ]
    client = _FakeSnapchatClient(lambda url: pages[len(client.calls) - 1])
    monkeypatch.setattr(snap_helpers, "create_client", lambda: client)

    items = list(
        snap_helpers.fetch_snapchat_data(
            cast(Any, _FakeSnapchatAPI()),
            "https://example.test/organizations",
            "organizations",
            "organization",
        )
    )

    assert [item["id"] for item in items] == ["1", "2"]
    assert "limit" not in client.calls[0][1]
    assert client.calls[1][1]["cursor"] == "next-page"


def test_invoices_fetch_accounts_without_the_invoice_interval(tmp_path, monkeypatch):
    from omniload.source.snapchat_ads import adapter as snap_adapter
    from omniload.source.snapchat_ads import helpers as snap_helpers
    from omniload.source.snapchat_ads.client import SnapchatAdsAPI

    def handler(url):
        if url.endswith("/organizations/org1/adaccounts"):
            return {
                "request_status": "SUCCESS",
                "adaccounts": [
                    {
                        "sub_request_status": "SUCCESS",
                        "adaccount": {
                            "id": "acct1",
                            "updated_at": "2023-12-01T00:00:00Z",
                        },
                    }
                ],
            }
        if url.endswith("/adaccounts/acct1/invoices"):
            return {
                "request_status": "SUCCESS",
                "invoices": [
                    {
                        "sub_request_status": "SUCCESS",
                        "invoice": {
                            "id": "inv2",
                            "last_modified": "2024-02-15T00:00:00Z",
                        },
                    },
                    {
                        "sub_request_status": "SUCCESS",
                        "invoice": {
                            "id": "inv1",
                            "last_modified": "2024-01-15T00:00:00Z",
                        },
                    },
                    {
                        "sub_request_status": "SUCCESS",
                        "invoice": {
                            "id": "inv3",
                            "last_modified": "2024-03-01T00:00:00Z",
                        },
                    },
                ],
            }
        raise AssertionError(f"unexpected URL: {url}")

    client = _FakeSnapchatClient(handler)
    monkeypatch.setattr(snap_helpers, "create_client", lambda: client)
    monkeypatch.setattr(SnapchatAdsAPI, "get_headers", lambda self: {})

    source = snap_adapter.snapchat_ads_source(
        refresh_token="token",
        client_id="client",
        client_secret="secret",
        organization_id="org1",
        start_date="2024-02-01",
        end_date="2024-02-29",
    ).with_resources("invoices")
    pipeline = _snapchat_pipeline(tmp_path)
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client_sql:
        rows = client_sql.execute_sql("select id from invoices order by id")

    assert [row[0] for row in rows] == ["inv2"]
    assert any(
        url.endswith("/organizations/org1/adaccounts") for url, _ in client.calls
    )


def test_campaigns_honour_interval_and_merge_two_runs(tmp_path, monkeypatch):
    from omniload.source.snapchat_ads import adapter as snap_adapter
    from omniload.source.snapchat_ads import helpers as snap_helpers
    from omniload.source.snapchat_ads.client import SnapchatAdsAPI

    campaigns = [
        {
            "id": "c3",
            "name": "newest",
            "updated_at": "2024-02-20T00:00:00Z",
        },
        {
            "id": "c2",
            "name": "middle",
            "updated_at": "2024-02-10T00:00:00Z",
        },
        {
            "id": "c1",
            "name": "too-old",
            "updated_at": "2024-01-15T00:00:00Z",
        },
        {
            "id": "c4",
            "name": "too-new",
            "updated_at": "2024-03-01T00:00:00Z",
        },
    ]

    def handler(url):
        if url.endswith("/adaccounts/acct1/campaigns"):
            return {
                "request_status": "SUCCESS",
                "campaigns": [
                    {"sub_request_status": "SUCCESS", "campaign": row}
                    for row in campaigns
                ],
            }
        raise AssertionError(f"unexpected URL: {url}")

    client = _FakeSnapchatClient(handler)
    monkeypatch.setattr(snap_helpers, "create_client", lambda: client)
    monkeypatch.setattr(SnapchatAdsAPI, "get_headers", lambda self: {})

    source = snap_adapter.snapchat_ads_source(
        refresh_token="token",
        client_id="client",
        client_secret="secret",
        ad_account_id=["acct1"],
        start_date="2024-02-01",
        end_date="2024-02-29",
    ).with_resources("campaigns")
    pipeline = _snapchat_pipeline(tmp_path)
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client_sql:
        rows = client_sql.execute_sql("select id, name from campaigns order by id")
    assert [(row[0], row[1]) for row in rows] == [
        ("c2", "middle"),
        ("c3", "newest"),
    ]
    assert client.calls[0][1]["limit"] == 1000

    campaigns[:] = [
        {
            "id": "c5",
            "name": "april",
            "updated_at": "2024-04-01T00:00:00Z",
        },
        {
            "id": "c2",
            "name": "march-update",
            "updated_at": "2024-03-10T00:00:00Z",
        },
        {
            "id": "c1",
            "name": "too-old",
            "updated_at": "2024-01-15T00:00:00Z",
        },
    ]
    source = snap_adapter.snapchat_ads_source(
        refresh_token="token",
        client_id="client",
        client_secret="secret",
        ad_account_id=["acct1"],
        start_date="2024-02-01",
        end_date="2024-04-30",
    ).with_resources("campaigns")
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client_sql:
        rows = client_sql.execute_sql("select id, name from campaigns order by id")
    assert [(row[0], row[1]) for row in rows] == [
        ("c2", "march-update"),
        ("c3", "newest"),
        ("c5", "april"),
    ]


def test_replace_table_without_date_filter_refuses_interval():
    from datetime import datetime

    from omniload.error import ValidationError
    from omniload.source.snapchat_ads.api import SnapchatAdsSource

    with pytest.raises(ValidationError, match="does not support"):
        SnapchatAdsSource().dlt_source(
            "snapchatads://?refresh_token=r&client_id=c&client_secret=s&organization_id=o",
            "members",
            interval_start=datetime(2024, 2, 1),
        )


def test_campaigns_older_interval_after_newer_loads_older_rows(tmp_path, monkeypatch):
    from omniload.source.snapchat_ads import adapter as snap_adapter
    from omniload.source.snapchat_ads import helpers as snap_helpers
    from omniload.source.snapchat_ads.client import SnapchatAdsAPI

    rows = [
        {"id": "jan", "name": "january", "updated_at": "2024-01-15T00:00:00Z"},
        {"id": "mar", "name": "march", "updated_at": "2024-03-15T00:00:00Z"},
    ]

    def handler(url):
        if url.endswith("/adaccounts/acct1/campaigns"):
            return {
                "request_status": "SUCCESS",
                "campaigns": [
                    {"sub_request_status": "SUCCESS", "campaign": row} for row in rows
                ],
            }
        raise AssertionError(f"unexpected URL: {url}")

    client = _FakeSnapchatClient(handler)
    monkeypatch.setattr(snap_helpers, "create_client", lambda: client)
    monkeypatch.setattr(SnapchatAdsAPI, "get_headers", lambda self: {})
    pipeline = _snapchat_pipeline(tmp_path)

    for start, end in [("2024-03-01", "2024-03-31"), ("2024-01-01", "2024-01-31")]:
        source = snap_adapter.snapchat_ads_source(
            refresh_token="token",
            client_id="client",
            client_secret="secret",
            ad_account_id=["acct1"],
            start_date=start,
            end_date=end,
        ).with_resources("campaigns")
        info = pipeline.run(source)
        assert not info.has_failed_jobs

    with pipeline.sql_client() as sql_client:
        loaded = sql_client.execute_sql("select id from campaigns order by id")
    assert [row[0] for row in loaded] == ["jan", "mar"]


def test_campaigns_interval_end_without_start_loads_up_to_end(tmp_path, monkeypatch):
    from omniload.source.snapchat_ads import adapter as snap_adapter
    from omniload.source.snapchat_ads import helpers as snap_helpers
    from omniload.source.snapchat_ads.client import SnapchatAdsAPI

    rows = [
        {"id": "jan", "updated_at": "2024-01-15T00:00:00Z"},
        {"id": "feb", "updated_at": "2024-02-15T00:00:00Z"},
        {"id": "mar", "updated_at": "2024-03-15T00:00:00Z"},
    ]

    def handler(url):
        if url.endswith("/adaccounts/acct1/campaigns"):
            return {
                "request_status": "SUCCESS",
                "campaigns": [
                    {"sub_request_status": "SUCCESS", "campaign": row} for row in rows
                ],
            }
        raise AssertionError(f"unexpected URL: {url}")

    monkeypatch.setattr(
        snap_helpers, "create_client", lambda: _FakeSnapchatClient(handler)
    )
    monkeypatch.setattr(SnapchatAdsAPI, "get_headers", lambda self: {})
    source = snap_adapter.snapchat_ads_source(
        refresh_token="token",
        client_id="client",
        client_secret="secret",
        ad_account_id=["acct1"],
        end_date="2024-02-29",
    ).with_resources("campaigns")
    pipeline = _snapchat_pipeline(tmp_path)
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as sql_client:
        loaded = sql_client.execute_sql("select id from campaigns order by id")
    assert [row[0] for row in loaded] == ["feb", "jan"]


def test_transactions_interval_merges_by_id(tmp_path, monkeypatch):
    from omniload.source.snapchat_ads import adapter as snap_adapter
    from omniload.source.snapchat_ads import helpers as snap_helpers
    from omniload.source.snapchat_ads.client import SnapchatAdsAPI

    rows = [
        {"id": "t1", "updated_at": "2024-01-15T00:00:00Z"},
        {"id": "t2", "updated_at": "2024-02-15T00:00:00Z"},
        {"id": "t3", "updated_at": "2024-03-15T00:00:00Z"},
    ]

    class Client(_FakeSnapchatClient):
        def get(self, url, headers=None, params=None):
            self.calls.append((url, dict(params or {})))
            return _FakeSnapchatResponse(
                {
                    "request_status": "SUCCESS",
                    "transactions": [
                        {"sub_request_status": "SUCCESS", "transaction": row}
                        for row in rows
                    ],
                }
            )

    client = Client(lambda url: {})
    monkeypatch.setattr(snap_helpers, "create_client", lambda: client)
    monkeypatch.setattr(SnapchatAdsAPI, "get_headers", lambda self: {})
    pipeline = _snapchat_pipeline(tmp_path)

    full = snap_adapter.snapchat_ads_source(
        refresh_token="token",
        client_id="client",
        client_secret="secret",
        organization_id="org1",
    ).with_resources("transactions")
    info = pipeline.run(full)
    assert not info.has_failed_jobs

    rows[:] = [rows[1]]
    windowed = snap_adapter.snapchat_ads_source(
        refresh_token="token",
        client_id="client",
        client_secret="secret",
        organization_id="org1",
        start_date="2024-02-01",
        end_date="2024-02-29",
    ).with_resources("transactions")
    info = pipeline.run(windowed)
    assert not info.has_failed_jobs
    assert client.calls[-1][1] == {
        "start_time": "2024-02-01T00:00:00",
        "end_time": "2024-02-29T23:59:59",
    }
    with pipeline.sql_client() as sql_client:
        loaded = sql_client.execute_sql("select id from transactions order by id")
    assert [row[0] for row in loaded] == ["t1", "t2", "t3"]


def test_invoices_with_account_id_uses_single_id_path(tmp_path, monkeypatch):
    from omniload.source.snapchat_ads import adapter as snap_adapter
    from omniload.source.snapchat_ads import helpers as snap_helpers
    from omniload.source.snapchat_ads.client import SnapchatAdsAPI

    def handler(url):
        if url.endswith("/adaccounts/acct1/invoices"):
            return {
                "request_status": "SUCCESS",
                "invoices": [
                    {
                        "sub_request_status": "SUCCESS",
                        "invoice": {
                            "id": "inv1",
                            "last_modified": "2024-02-15T00:00:00Z",
                        },
                    }
                ],
            }
        raise AssertionError(f"unexpected URL: {url}")

    client = _FakeSnapchatClient(handler)
    monkeypatch.setattr(snap_helpers, "create_client", lambda: client)
    monkeypatch.setattr(SnapchatAdsAPI, "get_headers", lambda self: {})
    source = snap_adapter.snapchat_ads_source(
        refresh_token="token",
        client_id="client",
        client_secret="secret",
        ad_account_id=["acct1"],
    ).with_resources("invoices")
    pipeline = _snapchat_pipeline(tmp_path)
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    assert client.calls[0][0].endswith("/adaccounts/acct1/invoices")
    with pipeline.sql_client() as sql_client:
        loaded = sql_client.execute_sql("select id from invoices order by id")
    assert [row[0] for row in loaded] == ["inv1"]


def test_campaigns_interval_includes_millisecond_timestamp_at_start(
    tmp_path, monkeypatch
):
    from omniload.source.snapchat_ads import adapter as snap_adapter
    from omniload.source.snapchat_ads import helpers as snap_helpers
    from omniload.source.snapchat_ads.client import SnapchatAdsAPI

    rows = [
        {
            "id": "midnight",
            "name": "first-second",
            "updated_at": "2024-03-01T00:00:00.000Z",
        },
        {"id": "mar", "name": "march", "updated_at": "2024-03-15T00:00:00.000Z"},
    ]

    def handler(url):
        if url.endswith("/adaccounts/acct1/campaigns"):
            return {
                "request_status": "SUCCESS",
                "campaigns": [
                    {"sub_request_status": "SUCCESS", "campaign": row} for row in rows
                ],
            }
        raise AssertionError(f"unexpected URL: {url}")

    monkeypatch.setattr(
        snap_helpers, "create_client", lambda: _FakeSnapchatClient(handler)
    )
    monkeypatch.setattr(SnapchatAdsAPI, "get_headers", lambda self: {})
    source = snap_adapter.snapchat_ads_source(
        refresh_token="token",
        client_id="client",
        client_secret="secret",
        ad_account_id=["acct1"],
        start_date="2024-03-01",
        end_date="2024-03-31",
    ).with_resources("campaigns")
    pipeline = _snapchat_pipeline(tmp_path)
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as sql_client:
        loaded = sql_client.execute_sql("select id from campaigns order by id")
    assert [row[0] for row in loaded] == ["mar", "midnight"]
