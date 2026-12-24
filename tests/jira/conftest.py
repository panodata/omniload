import os
from typing import Iterator

import pytest
import requests_mock
from dlt.common.configuration.container import Container
from dlt.common.configuration.specs import PluggableRunContext
from dlt.common.pipeline import PipelineContext
from dlt.common.runtime.run_context import RunContext
from dlt.destinations.impl.duckdb.configuration import DuckDbCredentials

from tests.jira.utils import JiraMock, load_captured, make_issue


class _MockableRunContext(RunContext):
    """Run context whose data dir the isolated fixture can point at a temporary folder."""

    @classmethod
    def from_context(cls, ctx) -> "_MockableRunContext":
        clone = cls(ctx.run_dir)
        clone._name = ctx.name
        clone._global_dir = ctx.global_dir
        clone._run_dir = ctx.run_dir
        clone._settings_dir = ctx.settings_dir
        clone._data_dir = ctx.data_dir
        return clone


@pytest.fixture(autouse=True)
def _isolated_dlt_run(tmp_path: pytest.TempPathFactory) -> Iterator[None]:
    """Keep each test's pipelines and environment changes out of the repository."""
    saved_environ = os.environ.copy()
    ctx = PluggableRunContext()
    mock = _MockableRunContext.from_context(ctx.context)
    mock._global_dir = mock._data_dir = str(tmp_path / "dlt")
    ctx.context = mock
    with Container().injectable_context(ctx):
        DuckDbCredentials.database = ":pipeline:"
        yield
    if Container()[PipelineContext].is_active():
        Container()[PipelineContext].deactivate()
    os.environ.clear()
    os.environ.update(saved_environ)


@pytest.fixture
def http_mock() -> Iterator[requests_mock.Mocker]:
    with requests_mock.Mocker() as m:
        yield m


@pytest.fixture
def jira_mock(http_mock: requests_mock.Mocker) -> JiraMock:
    return JiraMock(http_mock)


@pytest.fixture
def captured_mock(http_mock: requests_mock.Mocker) -> JiraMock:
    """Serves field metadata and issues captured from the test site, kept in `captured`"""
    captured = load_captured()
    jira_mock = JiraMock(http_mock, fields=captured["fields"])
    jira_mock.add_issues(*captured["issues"])
    jira_mock.captured = captured
    return jira_mock


@pytest.fixture
def search_mock(http_mock: requests_mock.Mocker) -> JiraMock:
    """Serves issues found by two overlapping JQL queries"""
    jira_mock = JiraMock(http_mock)
    jira_mock.add_issues(
        *(make_issue(n, "2024-01-15T10:30:00.000+0000") for n in range(1, 5))
    )
    jira_mock.jql_results = {
        "(project = X) ORDER BY updated ASC": ["1", "2", "3"],
        "(project = Y) ORDER BY updated ASC": ["2", "4"],
    }
    return jira_mock
