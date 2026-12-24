"""Direct Notifier.prepare validation paths."""

import pytest

from omniload.error import ValidationError
from omniload.model import LoadRequest
from omniload.util.notify import Notifier


def test_prepare_without_any_input_returns_none():
    request = LoadRequest(source_uri="csv://in.csv", dest_uri="duckdb:///out.db")

    assert Notifier.prepare(request) is None


def test_prepare_refuses_an_unknown_notify_on():
    request = LoadRequest(
        source_uri="csv://in.csv",
        dest_uri="duckdb:///out.db",
        notify=["json://127.0.0.1/"],
        notify_on="sometimes",
    )

    with pytest.raises(ValidationError, match="--notify-on must be one of"):
        Notifier.prepare(request)
