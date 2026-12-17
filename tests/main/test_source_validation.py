"""Source validation errors surface as `ValidationError`, not tracebacks."""

import pytest

from omniload import ValidationError, run_ingest
from omniload.core.factory import SourceDestinationFactory
from omniload.error import MissingValueError, UnsupportedResourceError
from tests.util import invoke_ingest_command
from tests.util.common import has_exception


class _FailingSource:
    def __init__(self, exc):
        self.exc = exc

    def handles_incrementality(self) -> bool:
        return False

    def dlt_source(self, uri, table, **kwargs):
        raise self.exc


@pytest.mark.parametrize(
    "error",
    [
        ValueError("Resource 'nope' is not supported"),
        MissingValueError("api_key", "Example"),
        UnsupportedResourceError("nope", "Example"),
    ],
)
def test_run_ingest_wraps_source_errors_as_validation_errors(
    tmp_path, monkeypatch, error
):
    monkeypatch.setattr(
        SourceDestinationFactory, "get_source", lambda self: _FailingSource(error)
    )

    with pytest.raises(ValidationError, match=str(error)) as excinfo:
        run_ingest(
            source_uri="file://placeholder.csv",
            dest_uri=f"duckdb:///{tmp_path / 'warehouse.duckdb'}",
            source_table="rows",
            dest_table="main.rows",
            progress="log",
        )

    assert excinfo.value.__cause__ is error


def test_cli_reports_source_errors_as_validation_failures(tmp_path, caplog):
    result = invoke_ingest_command(
        "gorgias://acme",
        "tickets",
        f"duckdb:///{tmp_path / 'warehouse.duckdb'}",
        "main.tickets",
        print_output=False,
    )

    assert result.exit_code != 0
    assert has_exception(result.exception, ValidationError)
    output = result.output + (getattr(result, "stderr", "") or "")
    assert "Validation failed:" in caplog.text
    assert "api_key" in caplog.text
    assert "Traceback" not in output


def test_unknown_source_scheme_is_a_validation_error(tmp_path):
    with pytest.raises(ValidationError, match="Unsupported source scheme"):
        run_ingest(
            source_uri="no-such-source://",
            dest_uri=f"duckdb:///{tmp_path / 'warehouse.duckdb'}",
            source_table="rows",
            dest_table="main.rows",
            progress="log",
        )


def test_destination_configuration_errors_are_validation_errors(tmp_path):
    source = tmp_path / "people.csv"
    source.write_text("id,name\n1,Alice\n")

    with pytest.raises(ValidationError, match="bucket is required"):
        run_ingest(
            source_uri=f"csv://{source}",
            source_table="people",
            dest_uri="athena://?access_key_id=key&secret_access_key=secret"
            "&region_name=us-east-1",
            dest_table="analytics.people",
            progress="log",
        )


def test_refused_incremental_key_is_a_validation_error(tmp_path):
    source = tmp_path / "people.csv"
    source.write_text("id,name\n1,Alice\n")

    with pytest.raises(ValidationError, match="takes care of incrementality"):
        run_ingest(
            source_uri=f"file://{source}",
            source_table="people",
            dest_uri=f"duckdb:///{tmp_path / 'warehouse.duckdb'}",
            dest_table="main.people",
            incremental_key="id",
            progress="log",
        )


@pytest.mark.parametrize(
    "options",
    [{"full_refresh": True}, {"pipelines_dir": "/tmp/omniload-pipelines"}],
    ids=["full-refresh", "pipelines-dir"],
)
def test_unknown_destination_scheme_is_wrapped_before_run_options(tmp_path, options):
    with pytest.raises(ValidationError, match="Unsupported destination scheme"):
        run_ingest(
            source_uri=f"file://{tmp_path / 'people.csv'}",
            source_table="people",
            dest_uri="no-such-destination://",
            dest_table="main.people",
            progress="log",
            **options,
        )
