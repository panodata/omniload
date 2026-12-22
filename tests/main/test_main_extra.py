"""CLI entry points and exit statuses."""

import runpy
from types import SimpleNamespace

import typer
from typer.testing import CliRunner

import omniload.main
from omniload.error import IngestJobError
from omniload.main import app, main


def test_version_command_prints_the_package_version():
    result = CliRunner().invoke(app, ["version"])

    assert result.exit_code == 0
    assert result.stdout.strip() == f"v{omniload.__version__}"


def test_ingest_job_error_exits_with_status_one(monkeypatch):
    def raise_job_error(**kwargs):
        job = SimpleNamespace(
            job_file_info=SimpleNamespace(job_id=lambda: "job-1"),
            failed_message="load failed",
        )
        raise IngestJobError([job])

    monkeypatch.setattr(omniload.main, "run_ingest", raise_job_error)

    result = CliRunner().invoke(
        app,
        ["ingest", "--source-uri", "csv://in.csv", "--dest-uri", "duckdb:///out.db"],
        catch_exceptions=False,
    )

    assert result.exit_code == 1


def test_main_entrypoint_invokes_the_typer_app(monkeypatch):
    calls = []
    monkeypatch.setattr(omniload.main, "app", lambda: calls.append(True))

    main()

    assert calls == [True]


def test_module_entrypoint_invokes_the_typer_app(monkeypatch):
    calls = []
    monkeypatch.setattr(
        typer.Typer,
        "__call__",
        lambda self, *args, **kwargs: calls.append(True),
    )

    runpy.run_module("omniload.main", run_name="__main__")

    assert calls == [True]
