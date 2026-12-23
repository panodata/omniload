"""Public exception messages format their inputs."""

from types import SimpleNamespace

import requests

from omniload.error import (
    HTTPError,
    IngestJobError,
    MissingValueError,
    ProcessingError,
    UnsupportedResourceError,
)


def test_missing_value_error_names_the_value_and_source():
    assert str(MissingValueError("api_key", "Example")) == (
        "api_key is required to connect to Example"
    )


def test_unsupported_resource_error_names_the_resource_and_source():
    message = str(UnsupportedResourceError("orders", "Example"))
    assert message.startswith("Resource 'orders' is not supported for Example source")
    assert "github.com/panodata/omniload" in message


def test_http_error_includes_status_and_body():
    response = requests.Response()
    response.status_code = 503
    response._content = b"service unavailable"

    error = HTTPError(requests.HTTPError(response=response))

    assert str(error) == "HTTP 503: service unavailable"


def test_processing_error_names_source_and_detail():
    assert str(ProcessingError("bad row", "Example")) == (
        "Processing error in Example source: bad row"
    )


def test_ingest_job_error_lists_failed_jobs():
    jobs = [
        SimpleNamespace(
            job_file_info=SimpleNamespace(job_id=lambda: "job-1"),
            failed_message="disk full",
        ),
        SimpleNamespace(
            job_file_info=SimpleNamespace(job_id=lambda: "job-2"),
            failed_message="timeout",
        ),
    ]

    error = IngestJobError(jobs)

    assert error.failed_jobs is jobs
    assert str(error) == ("2 load job(s) failed: job-1: disk full, job-2: timeout")
