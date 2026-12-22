"""HTTP retry predicate behavior."""

from types import SimpleNamespace

from omniload.util.http import create_client, retry_on_status_code


def test_retry_predicate_ignores_a_missing_response():
    retry = retry_on_status_code([502])

    assert retry(None, RuntimeError("boom")) is False


def test_retry_predicate_matches_only_the_configured_statuses():
    retry = retry_on_status_code([502, 503])

    assert retry(SimpleNamespace(status_code=502), None) is True
    assert retry(SimpleNamespace(status_code=503), None) is True
    assert retry(SimpleNamespace(status_code=500), None) is False


def test_create_client_uses_default_retry_status(monkeypatch):
    import dlt.sources.helpers.requests as dlt_requests

    seen = {}

    class Client:
        def __init__(self, **kwargs):
            seen.update(kwargs)
            self.session = SimpleNamespace()

    monkeypatch.setattr(dlt_requests, "Client", Client)

    session = create_client()

    assert session is not None
    retry = seen["retry_condition"]
    assert retry(SimpleNamespace(status_code=502), None) is True
    assert retry(SimpleNamespace(status_code=500), None) is False
