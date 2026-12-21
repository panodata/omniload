"""Test isolation for the upstream Salesforce mock tests."""

import os
from typing import Iterator

import pytest
from dlt.common.configuration.container import Container
from dlt.common.configuration.specs import PluggableRunContext
from dlt.common.pipeline import PipelineContext
from dlt.common.runtime.run_context import RunContext
from dlt.destinations.impl.duckdb.configuration import DuckDbCredentials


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
