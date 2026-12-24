import dlt
import pytest
from dlt_filesystem.target.remote import S3Destination


@pytest.fixture
def bucket(monkeypatch, tmp_path):
    """Return the directory that stands in for the S3 bucket of a load."""
    directory = tmp_path / "bucket"
    monkeypatch.setattr(
        S3Destination,
        "dlt_dest",
        lambda *_, **__: dlt.destinations.filesystem(str(directory)),
    )
    return directory
