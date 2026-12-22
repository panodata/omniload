"""Databricks OAuth token exchange validates inputs and failures."""

import pytest
import requests

from omniload.util.auth import get_databricks_oauth_token


def _response(status_code, body):
    response = requests.Response()
    response.status_code = status_code
    response._content = body
    return response


@pytest.mark.parametrize(
    "kwargs",
    [
        {"server_hostname": "", "client_id": "id", "client_secret": "secret"},
        {"server_hostname": "host", "client_id": "", "client_secret": "secret"},
        {"server_hostname": "host", "client_id": "id", "client_secret": ""},
    ],
)
def test_missing_oauth_input_is_refused(kwargs, monkeypatch):
    def unexpected_post(*args, **kwargs):
        raise AssertionError("the token endpoint must not be called")

    monkeypatch.setattr(requests, "post", unexpected_post)

    with pytest.raises(ValueError, match="is required for OAuth token exchange"):
        get_databricks_oauth_token(**kwargs)


def test_connection_failure_is_reported(monkeypatch):
    def fail(*args, **kwargs):
        raise requests.exceptions.ConnectionError("connection reset")

    monkeypatch.setattr(requests, "post", fail)

    with pytest.raises(ValueError, match="Failed to connect to Databricks OAuth"):
        get_databricks_oauth_token("host", "id", "secret")


def test_http_failure_reports_the_status(monkeypatch):
    monkeypatch.setattr(
        requests, "post", lambda *args, **kwargs: _response(401, b"unauthorized")
    )

    with pytest.raises(ValueError, match="HTTP 401"):
        get_databricks_oauth_token("host", "id", "secret")


def test_invalid_json_response_is_reported(monkeypatch):
    monkeypatch.setattr(
        requests, "post", lambda *args, **kwargs: _response(200, b"not json")
    )

    with pytest.raises(ValueError, match="Invalid JSON response"):
        get_databricks_oauth_token("host", "id", "secret")


def test_missing_access_token_is_reported(monkeypatch):
    monkeypatch.setattr(
        requests, "post", lambda *args, **kwargs: _response(200, b'{"token": "x"}')
    )

    with pytest.raises(ValueError, match="missing 'access_token' field"):
        get_databricks_oauth_token("host", "id", "secret")


def test_successful_exchange_returns_the_access_token(monkeypatch):
    calls = []

    def post(url, **kwargs):
        calls.append((url, kwargs))
        return _response(200, b'{"access_token": "token-value"}')

    monkeypatch.setattr(requests, "post", post)

    assert get_databricks_oauth_token("host", "id", "secret") == "token-value"
    assert calls[0][0] == "https://host/oidc/v1/token"
    assert calls[0][1]["auth"] == ("id", "secret")
