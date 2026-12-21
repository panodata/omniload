"""Jira source: rewritten dlt source tables, intervals and archive filtering."""

import json
import re
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlparse

import duckdb
import pytest
import requests
from requests.adapters import HTTPAdapter

from omniload import run_ingest
from omniload.error import ValidationError
from omniload.source.jira.api import JiraSource

URI = "jira://company.atlassian.net?email=user%40example.com&api_token=token"

FIELDS = [
    {
        "id": "updated",
        "key": "updated",
        "name": "Updated",
        "custom": False,
        "clauseNames": ["updated"],
        "schema": {"type": "datetime", "system": "updated"},
    },
    {
        "id": "summary",
        "key": "summary",
        "name": "Summary",
        "custom": False,
        "clauseNames": ["summary"],
        "schema": {"type": "string", "system": "summary"},
    },
]

ISSUES: dict[str, dict] = {
    "1": {
        "id": "1",
        "key": "KAN-1",
        "fields": {
            "summary": "before",
            "updated": "2023-12-01T10:30:00.000+0000",
        },
    },
    "2": {
        "id": "2",
        "key": "KAN-2",
        "fields": {
            "summary": "inside",
            "updated": "2024-01-15T10:30:00.000+0000",
        },
    },
    "3": {
        "id": "3",
        "key": "KAN-3",
        "fields": {
            "summary": "after",
            "updated": "2024-03-01T10:30:00.000+0000",
        },
    },
}


def _response(request, body=None, status=200):
    response = requests.Response()
    response.status_code = status
    response.url = request.url
    response.request = request
    response._content = json.dumps(body).encode() if body is not None else b""
    response.raw = __import__("io").BytesIO(response._content)
    return response


class FakeJira:
    """Answers the Jira endpoints used by the source without network access."""

    def __init__(self):
        self.searches = []
        self.bulk_fetches = []
        self.project_params = []
        self.projects = [
            {"id": "1", "key": "LIVE", "name": "Live"},
            {"id": "2", "key": "OLD", "name": "Archived", "archived": True},
        ]

    def send(self, request, **_kwargs):
        url = urlparse(request.url)
        params = {k: v[0] for k, v in parse_qs(url.query).items()}
        assert url.hostname == "company.atlassian.net", url.hostname
        if url.path == "/rest/api/2/field":
            return _response(request, FIELDS)
        if url.path == "/rest/api/2/myself":
            return _response(request, {"accountId": "me", "timeZone": "UTC"})
        if url.path == "/rest/api/2/search/jql":
            self.searches.append(params)
            ids = self._matching_ids(params["jql"])
            return _response(
                request,
                {"issues": [{"id": issue_id} for issue_id in ids], "isLast": True},
            )
        if url.path == "/rest/api/2/issue/bulkfetch":
            body = json.loads(request.body)
            self.bulk_fetches.append(body)
            issues = []
            for issue_id in body["issueIdsOrKeys"]:
                issue = json.loads(json.dumps(ISSUES[issue_id]))
                issue["fields"] = {
                    key: value
                    for key, value in issue["fields"].items()
                    if key in body["fields"]
                }
                issues.append(issue)
            return _response(request, {"issues": issues, "issueErrors": []})
        if url.path == "/rest/api/3/project/search":
            self.project_params.append(params)
            return _response(
                request,
                {"values": self.projects, "total": len(self.projects), "isLast": True},
            )
        raise AssertionError((request.method, request.url))

    def _matching_ids(self, jql):
        bounds = [
            (
                op,
                datetime.strptime(literal, "%Y-%m-%d %H:%M").replace(
                    tzinfo=timezone.utc
                ),
            )
            for op, literal in re.findall(r'updated\s*(>=|<=|>|<)\s*"([^"]+)"', jql)
        ]
        matching = []
        for issue_id, issue in ISSUES.items():
            updated = datetime.fromisoformat(
                issue["fields"]["updated"].replace("+0000", "+00:00")
            )
            if all(
                {
                    ">=": updated >= bound,
                    "<=": updated <= bound,
                    ">": updated > bound,
                    "<": updated < bound,
                }[op]
                for op, bound in bounds
            ):
                matching.append((updated, issue_id))
        order = re.search(r"ORDER BY updated (ASC|DESC)", jql, re.IGNORECASE)
        descending = bool(order and order.group(1).upper() == "DESC")
        matching.sort(key=lambda item: item[0], reverse=descending)
        return [issue_id for _, issue_id in matching]


@pytest.fixture
def jira(monkeypatch):
    fake = FakeJira()
    monkeypatch.setattr(
        HTTPAdapter,
        "send",
        lambda _self, request, **kwargs: fake.send(request, **kwargs),
    )
    return fake


def test_jira_resources_and_old_tables():
    for table in (
        "issues",
        "issue_comments",
        "issue_changelogs",
        "worklogs",
        "issue_fields",
        "users",
        "workflows",
        "workflow_statuses",
        "projects",
    ):
        source = JiraSource().dlt_source(URI, table)
        assert table in source.selected_resources

    assert JiraSource().dlt_source(URI, "issues").name == "jira_source"
    assert (
        JiraSource().declared_merge_key_resource(URI, "issue_comments")
        == "issue_comments"
    )
    assert JiraSource().declared_merge_key_resource(URI, "issues") is None

    removed = {
        "issue_types": "projects__issue_types",
        "statuses": "workflow_statuses",
        "priorities": "column on 'issues'",
        "resolutions": "column on 'issues'",
        "project_versions": "no replacement",
        "project_components": "no replacement",
        "events": "no replacement",
    }
    for table, replacement in removed.items():
        with pytest.raises(ValueError, match=replacement):
            JiraSource().dlt_source(URI, table)


@pytest.mark.parametrize(
    "host",
    ["jira.example.org", "company.atlassian.net.evil.example", "atlassian.net"],
)
def test_only_jira_cloud_hosts_are_accepted(host):
    with pytest.raises(ValueError, match="Only Jira Cloud sites are supported"):
        JiraSource().dlt_source(
            f"jira://{host}?email=user%40example.com&api_token=token", "issues"
        )


def test_interval_is_refused_for_replace_table():
    with pytest.raises(ValidationError, match="does not support --interval-start"):
        JiraSource().dlt_source(
            URI,
            "projects",
            interval_start=datetime(2024, 1, 1, tzinfo=timezone.utc),
        )


def test_issues_honour_interval_start_and_end(jira, tmp_path):
    database = tmp_path / "jira.duckdb"
    run_ingest(
        source_uri=URI,
        source_table="issues",
        dest_uri=f"duckdb:///{database}",
        dest_table="main.issues",
        progress="log",
        interval_start=datetime(2024, 1, 1, tzinfo=timezone.utc),
        interval_end=datetime(2024, 2, 1, tzinfo=timezone.utc),
    )

    assert jira.searches[-1]["jql"] == (
        'updated >= "2024-01-01 00:00" AND updated < "2024-02-01 00:01"'
        " ORDER BY updated ASC"
    )
    with duckdb.connect(str(database)) as connection:
        rows = connection.execute("SELECT id, summary FROM main.issues").fetchall()
    assert rows == [("2", "inside")]


def test_issues_honour_interval_end_without_start(jira, tmp_path):
    database = tmp_path / "jira_end.duckdb"
    run_ingest(
        source_uri=URI,
        source_table="issues",
        dest_uri=f"duckdb:///{database}",
        dest_table="main.issues",
        progress="log",
        interval_end=datetime(2024, 2, 1, tzinfo=timezone.utc),
    )

    assert jira.searches[-1]["jql"] == (
        'updated >= "1970-01-01 00:00" AND updated < "2024-02-01 00:01"'
        " ORDER BY updated ASC"
    )
    with duckdb.connect(str(database)) as connection:
        rows = connection.execute("SELECT id FROM main.issues ORDER BY id").fetchall()
    assert rows == [("1",), ("2",)]


def test_projects_skip_archived(jira, tmp_path):
    database = tmp_path / "jira_projects.duckdb"
    run_ingest(
        source_uri=URI,
        source_table="projects:skip_archived",
        dest_uri=f"duckdb:///{database}",
        dest_table="main.projects",
        progress="log",
    )
    assert jira.project_params[-1]["status"] == "live,archived"
    with duckdb.connect(str(database)) as connection:
        rows = connection.execute("SELECT id FROM main.projects").fetchall()
    assert rows == [("1",)]
