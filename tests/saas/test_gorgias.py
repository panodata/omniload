import unittest.mock as mock

import pytest
import requests
from dlt.common.pendulum import pendulum

from omniload.source.gorgias.helpers import (
    DEFAULT_RETRY_AFTER,
    REQUEST_TIMEOUT,
    RETRY_COUNT,
    GorgiasApi,
    convert_datetime_fields,
    find_latest_timestamp_from_page,
)


def _make_response(payload, status_code=200, headers=None):
    response = mock.Mock()
    response.status_code = status_code
    response.headers = headers or {}
    response.json.return_value = payload
    response.raise_for_status.return_value = None
    if status_code >= 400:
        response.raise_for_status.side_effect = requests.HTTPError(
            f"{status_code} error", response=response
        )
    return response


def test_convert_datetime_fields():
    item = {
        "key1": "val1",
        "created_datetime": "2024-06-20T07:39:36.514848+00:00",
        "sent_datetime": "2024-06-20T07:40:20.166593+00:00",
        "should_send_datetime": "2024-06-20T07:39:37.514848+00:00",
    }

    actual = convert_datetime_fields(item)

    assert actual == {
        "key1": "val1",
        "created_datetime": pendulum.datetime(2024, 6, 20, 7, 39, 36, 514848, tz="UTC"),
        "sent_datetime": pendulum.datetime(2024, 6, 20, 7, 40, 20, 166593, tz="UTC"),
        "should_send_datetime": pendulum.datetime(
            2024, 6, 20, 7, 39, 37, 514848, tz="UTC"
        ),
        "updated_datetime": pendulum.datetime(2024, 6, 20, 7, 40, 20, 166593, tz="UTC"),
    }


def test_find_latest_timestamp_from_page():
    items = [
        {
            "key1": "val1",
            "created_datetime": "2024-06-20T07:39:36.514848+00:00",
            "sent_datetime": "2024-06-20T07:40:20.166593+00:00",
            "should_send_datetime": "2024-06-20T07:39:37.514848+00:00",
        },
        {
            "key1": "val2",
            "created_datetime": "2024-06-20T07:39:36.514848+00:00",
            "sent_datetime": "2024-06-20T07:40:21.123123+00:00",
            "should_send_datetime": "2024-06-20T07:39:37.514848+00:00",
        },
    ]

    actual = find_latest_timestamp_from_page(items)

    assert actual == pendulum.datetime(2024, 6, 20, 7, 40, 21, 123123, tz="UTC")


def test_get_pages_retries_connection_error():
    client = GorgiasApi("example", "user@example.com", "api-key")
    connection_error = requests.ConnectionError("connection refused")
    success_response = _make_response({"data": [], "meta": {}})

    with (
        mock.patch(
            "omniload.source.gorgias.helpers.requests.get",
            side_effect=[connection_error, success_response],
        ) as get,
        mock.patch("omniload.source.gorgias.helpers.time.sleep") as sleep,
        mock.patch("omniload.source.gorgias.helpers.Limiter"),
    ):
        pages = list(client.get_pages("tickets"))

    assert pages == []
    assert get.call_count == 2
    for call in get.call_args_list:
        assert call.kwargs["timeout"] == REQUEST_TIMEOUT
    sleep.assert_called_once_with(DEFAULT_RETRY_AFTER)


def test_get_pages_retries_rate_limit():
    client = GorgiasApi("example", "user@example.com", "api-key")
    rate_limited_response = _make_response(
        {"data": []}, status_code=429, headers={"Retry-After": "7"}
    )
    success_response = _make_response({"data": [], "meta": {}})

    with (
        mock.patch(
            "omniload.source.gorgias.helpers.requests.get",
            side_effect=[rate_limited_response, success_response],
        ) as get,
        mock.patch("omniload.source.gorgias.helpers.time.sleep") as sleep,
        mock.patch("omniload.source.gorgias.helpers.Limiter"),
    ):
        pages = list(client.get_pages("tickets"))

    assert pages == []
    assert get.call_count == 2
    sleep.assert_called_once_with(7)


def test_get_pages_raises_last_exception_after_retries():
    client = GorgiasApi("example", "user@example.com", "api-key")
    connection_error = requests.ConnectionError("connection refused")

    with (
        mock.patch(
            "omniload.source.gorgias.helpers.requests.get",
            side_effect=connection_error,
        ) as get,
        mock.patch("omniload.source.gorgias.helpers.time.sleep"),
        mock.patch("omniload.source.gorgias.helpers.Limiter"),
    ):
        with pytest.raises(requests.ConnectionError, match="connection refused"):
            list(client.get_pages("tickets"))

    assert get.call_count == RETRY_COUNT
