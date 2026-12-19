# Copyright 2022-2025 ScaleVector
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Tests for Facebook ads source helpers"""

import pytest

from omniload.source.facebook_ads.helpers import parse_insights_table_to_source_kwargs


class TestParseInsightsTableToSourceKwargs:
    """Test cases for parse_insights_table_to_source_kwargs function"""

    def test_basic_facebook_insights(self):
        with pytest.raises(IndexError):
            parse_insights_table_to_source_kwargs("facebook_insights")

    def test_breakdown_name_only(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:ads_insights_age_and_gender"
        )

        expected = {
            "dimensions": ("age", "gender"),
            "fields": ("age", "gender"),
        }
        assert result == expected

    def test_breakdown_name_with_custom_metrics(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:ads_insights_country:impressions,clicks,spend"
        )

        expected = {
            "dimensions": ("country",),
            "fields": ["impressions", "clicks", "spend"],
        }
        assert result == expected

    def test_custom_dimensions_with_metrics(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:age,gender:impressions,clicks"
        )

        expected = {
            "level": None,
            "dimensions": ["age", "gender"],
            "fields": ["impressions", "clicks"],
        }
        assert result == expected

    def test_level_with_dimensions_and_metrics(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:campaign,age,gender:impressions,clicks,spend"
        )

        expected = {
            "level": "campaign",
            "dimensions": ["age", "gender"],
            "fields": ["impressions", "clicks", "spend"],
        }
        assert result == expected

    def test_single_custom_dimension_with_metrics(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:country:impressions,spend"
        )

        expected = {
            "level": None,
            "dimensions": ["country"],
            "fields": ["impressions", "spend"],
        }
        assert result == expected

    def test_multiple_levels_in_dimensions(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:account,campaign,age:impressions"
        )

        expected = {
            "level": "campaign",
            "dimensions": ["account", "age"],
            "fields": ["impressions"],
        }
        assert result == expected

    def test_ad_level_with_dimensions(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:ad,country,age:clicks,impressions"
        )

        expected = {
            "level": "ad",
            "dimensions": ["country", "age"],
            "fields": ["clicks", "impressions"],
        }
        assert result == expected

    def test_adset_level_with_single_dimension(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:adset,gender:spend"
        )

        expected = {
            "level": "adset",
            "dimensions": ["gender"],
            "fields": ["spend"],
        }
        assert result == expected

    def test_account_level_only(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:account:impressions,clicks"
        )

        expected = {
            "level": "account",
            "dimensions": [],
            "fields": ["impressions", "clicks"],
        }
        assert result == expected

    def test_empty_metrics_error(self):
        with pytest.raises(ValueError, match="Custom metrics must be provided"):
            parse_insights_table_to_source_kwargs("facebook_insights:age,gender:")

    def test_whitespace_in_metrics(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:age: impressions , clicks , spend "
        )

        expected = {
            "level": None,
            "dimensions": ["age"],
            "fields": ["impressions", "clicks", "spend"],
        }
        assert result == expected

    def test_predefined_breakdown_ads_insights(self):
        result = parse_insights_table_to_source_kwargs("facebook_insights:ads_insights")

        expected = {
            "dimensions": (),
            "fields": (),
        }
        assert result == expected

    def test_predefined_breakdown_platform_and_device(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:ads_insights_platform_and_device"
        )

        expected = {
            "dimensions": (
                "publisher_platform",
                "platform_position",
                "impression_device",
            ),
            "fields": ("publisher_platform", "platform_position", "impression_device"),
        }
        assert result == expected

    def test_predefined_breakdown_with_custom_metrics(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:ads_insights_region:custom_metric1,custom_metric2"
        )

        expected = {
            "dimensions": ("region",),
            "fields": ["custom_metric1", "custom_metric2"],
        }
        assert result == expected

    def test_complex_level_and_dimensions_scenario(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:account,campaign,adset,country,age,gender:impressions,clicks,spend,reach"
        )

        expected = {
            "level": "adset",
            "dimensions": ["account", "campaign", "country", "age", "gender"],
            "fields": ["impressions", "clicks", "spend", "reach"],
        }
        assert result == expected

    def test_campaign_level_with_campaign_id_field(self):
        result = parse_insights_table_to_source_kwargs(
            "facebook_insights:campaign:campaign_id,clicks"
        )

        expected = {
            "level": "campaign",
            "dimensions": [],
            "fields": ["campaign_id", "clicks"],
        }
        assert result == expected


class _FakeFbObject:
    def __init__(self, data):
        self._data = data

    def export_all_data(self):
        return dict(self._data)


class _FakeAdAccount:
    def __init__(self):
        self.campaigns = []
        self.ads = []
        self.leads = []
        self.campaign_calls = []
        self.ads_calls = []

    def get_campaigns(self, fields=None, params=None):
        self.campaign_calls.append({"fields": fields, "params": dict(params or {})})
        return [_FakeFbObject(row) for row in self.campaigns]

    def get_ads(self, fields=None, params=None):
        self.ads_calls.append({"fields": fields, "params": dict(params or {})})
        return [_FakeFbObject(row) for row in self.ads]

    def get_ad_sets(self, fields=None, params=None):
        return []

    def get_ad_creatives(self, fields=None, params=None):
        return []


class _FakeAd:
    leads_by_id = {}

    def __init__(self, ad_id):
        self.ad_id = ad_id

    def get_leads(self, fields=None, params=None):
        return [_FakeFbObject(row) for row in self.leads_by_id.get(self.ad_id, [])]


def _facebook_pipeline(tmp_path):
    import dlt

    return dlt.pipeline(
        pipeline_name="facebook_interval",
        destination=dlt.destinations.duckdb(str(tmp_path / "facebook.duckdb")),
        pipelines_dir=str(tmp_path),
        dataset_name="data",
    )


def _facebook_source(monkeypatch, account, **kwargs):
    import omniload.source.facebook_ads.adapter as adapter
    from omniload.source.facebook_ads.adapter import facebook_ads_source

    monkeypatch.setattr(adapter, "get_ads_account", lambda *args, **kw: account)
    return facebook_ads_source(
        account_id="123",
        access_token="token",
        interval_start=kwargs.get("interval_start"),
        interval_end=kwargs.get("interval_end"),
    )


def test_campaigns_honour_interval_without_updated_since(tmp_path, monkeypatch):
    account = _FakeAdAccount()
    account.campaigns = [
        {"id": "3", "name": "newest", "updated_time": "2024-02-20T00:00:00+0000"},
        {"id": "2", "name": "middle", "updated_time": "2024-02-10T00:00:00+0000"},
        {"id": "1", "name": "too-old", "updated_time": "2024-01-15T00:00:00+0000"},
        {"id": "4", "name": "too-new", "updated_time": "2024-03-01T00:00:00+0000"},
    ]
    source = _facebook_source(
        monkeypatch,
        account,
        interval_start="2024-02-01",
        interval_end="2024-02-29",
    ).with_resources("campaigns")
    pipeline = _facebook_pipeline(tmp_path)
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client:
        rows = client.execute_sql("select id, name from campaigns order by id")

    assert [(row[0], row[1]) for row in rows] == [
        ("2", "middle"),
        ("3", "newest"),
    ]
    assert "updated_since" not in account.campaign_calls[0]["params"]


def test_campaigns_merge_two_runs_does_not_drop_rows(tmp_path, monkeypatch):
    account = _FakeAdAccount()
    account.campaigns = [
        {"id": "2", "name": "february", "updated_time": "2024-02-10T00:00:00+0000"},
        {"id": "1", "name": "january", "updated_time": "2024-01-15T00:00:00+0000"},
    ]
    source = _facebook_source(
        monkeypatch,
        account,
        interval_start="2024-01-01",
        interval_end="2024-02-29",
    ).with_resources("campaigns")
    pipeline = _facebook_pipeline(tmp_path)
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client:
        rows = client.execute_sql("select id, name from campaigns order by id")
    assert [(row[0], row[1]) for row in rows] == [
        ("1", "january"),
        ("2", "february"),
    ]

    account.campaigns = [
        {"id": "3", "name": "april", "updated_time": "2024-04-01T00:00:00+0000"},
        {
            "id": "2",
            "name": "march-update",
            "updated_time": "2024-03-10T00:00:00+0000",
        },
        {"id": "1", "name": "january", "updated_time": "2024-01-15T00:00:00+0000"},
    ]
    source = _facebook_source(
        monkeypatch,
        account,
        interval_start="2024-01-01",
        interval_end="2024-04-30",
    ).with_resources("campaigns")
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client:
        rows = client.execute_sql("select id, name from campaigns order by id")
    assert [(row[0], row[1]) for row in rows] == [
        ("1", "january"),
        ("2", "march-update"),
        ("3", "april"),
    ]


def test_leads_honour_interval_start_and_end(tmp_path, monkeypatch):
    import omniload.source.facebook_ads.adapter as adapter

    _FakeAd.leads_by_id = {
        "ad1": [
            {"id": "lead3", "created_time": "2024-02-20T00:00:00+0000"},
            {"id": "lead2", "created_time": "2024-02-10T00:00:00+0000"},
            {"id": "lead1", "created_time": "2024-01-15T00:00:00+0000"},
            {"id": "lead4", "created_time": "2024-03-01T00:00:00+0000"},
        ]
    }
    monkeypatch.setattr(adapter, "Ad", _FakeAd)
    account = _FakeAdAccount()
    account.ads = [{"id": "ad1", "updated_time": "2024-02-15T00:00:00+0000"}]
    source = _facebook_source(
        monkeypatch,
        account,
        interval_start="2024-02-01",
        interval_end="2024-02-29",
    ).with_resources("leads")
    pipeline = _facebook_pipeline(tmp_path)
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client:
        rows = client.execute_sql("select id from leads order by id")

    assert [row[0] for row in rows] == ["lead2", "lead3"]

    _FakeAd.leads_by_id = {
        "ad1": [
            {"id": "lead4", "created_time": "2024-02-25T00:00:00+0000"},
            {"id": "lead2", "created_time": "2024-02-10T00:00:00+0000"},
        ]
    }
    source = _facebook_source(
        monkeypatch,
        account,
        interval_start="2024-02-01",
        interval_end="2024-02-29",
    ).with_resources("ads", "leads")
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client:
        rows = client.execute_sql("select id from leads order by id")
    assert [row[0] for row in rows] == ["lead2", "lead3", "lead4"]


def test_campaigns_interval_end_without_start_loads_up_to_end(tmp_path, monkeypatch):
    account = _FakeAdAccount()
    account.campaigns = [
        {"id": "1", "name": "january", "updated_time": "2024-01-15T00:00:00+0000"},
        {"id": "2", "name": "february", "updated_time": "2024-02-15T00:00:00+0000"},
        {"id": "3", "name": "march", "updated_time": "2024-03-15T00:00:00+0000"},
    ]
    source = _facebook_source(
        monkeypatch,
        account,
        interval_end="2024-02-29",
    ).with_resources("campaigns")
    pipeline = _facebook_pipeline(tmp_path)
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client:
        rows = client.execute_sql("select id from campaigns order by id")
    assert [row[0] for row in rows] == ["1", "2"]


def test_leads_interval_end_without_start_loads_up_to_end(tmp_path, monkeypatch):
    import omniload.source.facebook_ads.adapter as adapter

    _FakeAd.leads_by_id = {
        "ad1": [
            {"id": "lead1", "created_time": "2024-01-15T00:00:00+0000"},
            {"id": "lead2", "created_time": "2024-02-15T00:00:00+0000"},
            {"id": "lead3", "created_time": "2024-03-15T00:00:00+0000"},
        ]
    }
    monkeypatch.setattr(adapter, "Ad", _FakeAd)
    account = _FakeAdAccount()
    account.ads = [{"id": "ad1", "updated_time": "2024-02-15T00:00:00+0000"}]
    source = _facebook_source(
        monkeypatch,
        account,
        interval_end="2024-02-29",
    ).with_resources("leads")
    pipeline = _facebook_pipeline(tmp_path)
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client:
        rows = client.execute_sql("select id from leads order by id")
    assert [row[0] for row in rows] == ["lead1", "lead2"]


def test_leads_read_ads_without_date_bounds(tmp_path, monkeypatch):
    import omniload.source.facebook_ads.adapter as adapter

    _FakeAd.leads_by_id = {
        "ad1": [{"id": "lead1", "created_time": "2024-02-10T00:00:00+0000"}],
        "ad2": [{"id": "lead2", "created_time": "2024-02-10T00:00:00+0000"}],
        "ad3": [{"id": "lead3", "created_time": "2024-02-10T00:00:00+0000"}],
    }
    monkeypatch.setattr(adapter, "Ad", _FakeAd)
    account = _FakeAdAccount()
    account.ads = [
        {"id": "ad1", "updated_time": "2024-01-15T00:00:00+0000"},
        {"id": "ad2", "updated_time": "2024-02-15T00:00:00+0000"},
        {"id": "ad3", "updated_time": "2024-03-15T00:00:00+0000"},
    ]
    source = _facebook_source(
        monkeypatch,
        account,
        interval_start="2024-02-01",
        interval_end="2024-02-29",
    ).with_resources("leads")
    pipeline = _facebook_pipeline(tmp_path)
    info = pipeline.run(source)
    assert not info.has_failed_jobs
    with pipeline.sql_client() as client:
        rows = client.execute_sql("select id from leads order by id")
    assert [row[0] for row in rows] == ["lead1", "lead2", "lead3"]
    assert all("updated_since" not in call["params"] for call in account.ads_calls)
