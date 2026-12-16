"""Gorgias source helpers"""

import logging
import time
from typing import Any, Iterable, Optional, Tuple

from dlt.common.pendulum import pendulum
from dlt.common.typing import Dict, TAnyDateTime, TDataItems
from dlt.sources.helpers import requests
from pyrate_limiter import Duration, Limiter, Rate
from requests.auth import HTTPBasicAuth

from omniload.error import MissingValueError
from omniload.util.time import ensure_datetime_utc

logger = logging.getLogger(__name__)

RETRY_COUNT = 10
DEFAULT_RETRY_AFTER = 10
REQUEST_TIMEOUT = 30


def _get_retry_after(response: Optional[requests.Response]) -> int:
    """Return the numeric Retry-After header, or a sensible default."""
    if response is not None:
        retry_after = response.headers.get("Retry-After")
        if retry_after is not None:
            try:
                return int(retry_after)
            except (TypeError, ValueError):
                logger.warning(
                    f"Invalid Retry-After header from Gorgias API: {retry_after!r}"
                )
    return DEFAULT_RETRY_AFTER


def get_max_datetime_from_datetime_fields(
    item: Dict[str, Any],
) -> Tuple[Optional[str], Optional[pendulum.DateTime]]:
    """Get the maximum datetime from any field that ends with _datetime"""

    max_field_name = None
    max_field_value = None
    for field in item:
        if field.endswith("_datetime") and item[field] is not None:
            dt = ensure_datetime_utc(item[field])
            use_max = False
            if max_field_value is None:
                use_max = True
            elif dt > max_field_value:
                use_max = True
            if use_max:
                max_field_name = field
                max_field_value = dt

    return max_field_name, max_field_value


def convert_datetime_fields(item: Dict[str, Any]) -> Dict[str, Any]:
    for field in item:
        if field.endswith("_datetime") and item[field] is not None:
            item[field] = ensure_datetime_utc(item[field])

    if "updated_datetime" not in item:
        _, max_datetime = get_max_datetime_from_datetime_fields(item)
        item["updated_datetime"] = max_datetime

    return item


def find_latest_timestamp_from_page(
    items: list[Dict[str, Any]],
) -> Optional[pendulum.DateTime]:
    latest_time = None
    for item in items:
        _, max_field_value = get_max_datetime_from_datetime_fields(item)
        if not latest_time or (
            max_field_value and ensure_datetime_utc(max_field_value) > latest_time
        ):
            latest_time = max_field_value

    return latest_time


class GorgiasApi:
    """
    A Gorgias API client that can be used to get pages of data from Gorgias.
    """

    def __init__(
        self,
        domain: str,
        email: str,
        api_key: str,
    ) -> None:
        """
        Args:
            domain: The domain of your Gorgias account.
            email: The email associated with your Gorgias account.
            api_key: The API key for accessing the Gorgias API.
        """
        self.domain = domain
        self.email = email
        self.api_key = api_key

    def get_pages(
        self,
        resource: str,
        params: Optional[Dict[str, Any]] = None,
        start_date: Optional[TAnyDateTime] = None,
        end_date: Optional[pendulum.DateTime] = None,
    ) -> Iterable[TDataItems]:
        """Get all pages from Gorgias using requests.
        Iterates through all pages and yield each page items.

        Args:
            resource: The resource to get pages for (e.g. products, orders, customers).
            params: Query params to include in the request.

        Yields:
            List of data items from the page
        """
        url = f"https://{self.domain}.gorgias.com/api/{resource}"
        rate = Rate(2, Duration.SECOND)
        limiter = Limiter(rate)

        start_date_obj = ensure_datetime_utc(start_date) if start_date else None

        if not params:
            params = {}

        params["limit"] = 100
        if "order_by" not in params:
            params["order_by"] = "updated_datetime:desc"

        while True:
            limiter.try_acquire(f"gorgias-{self.domain}")

            response = None
            last_exception = None
            # Retry connection errors and rate limits before giving up.
            for _ in range(RETRY_COUNT):
                response = None
                try:
                    response = requests.get(
                        url,
                        params=params,
                        auth=HTTPBasicAuth(self.email, self.api_key),
                        timeout=REQUEST_TIMEOUT,
                    )
                except requests.RequestException as exc:
                    last_exception = exc
                    retry_after = _get_retry_after(exc.response)
                    logger.warning(
                        "Got an error from Gorgias API, retrying after "
                        f"{retry_after} seconds: {exc}"
                    )
                    time.sleep(retry_after)
                    continue

                if response.status_code == 429:
                    retry_after = _get_retry_after(response)
                    logger.warning(
                        "Got a rate limit response from Gorgias API, retrying "
                        f"after {retry_after} seconds"
                    )
                    time.sleep(retry_after)
                    continue

                response.raise_for_status()
                break
            else:
                if last_exception is not None:
                    raise last_exception
                if response is not None:
                    response.raise_for_status()
                raise RuntimeError(
                    f"Gorgias API request to {url} failed after {RETRY_COUNT} attempts"
                )

            payload = response.json()
            data = payload.get("data") or []
            if len(data) == 0:
                break

            items = self.__filter_items_in_range(data, start_date, end_date)
            if len(items) > 0:
                yield items

            # if there is no cursor, yield the items first and then break the loop
            cursor = (payload.get("meta") or {}).get("next_cursor")
            params["cursor"] = cursor
            if not cursor:
                break

            if start_date_obj:
                max_datetime = find_latest_timestamp_from_page(data)
                if max_datetime is None:
                    raise MissingValueError("max_datetime", "Gorgias")
                if start_date_obj > ensure_datetime_utc(max_datetime):
                    break

    def __filter_items_in_range(
        self,
        items: list[Dict[str, Any]],
        start_date: Optional[TAnyDateTime],
        end_date: Optional[pendulum.DateTime],
    ) -> list[Dict[str, Any]]:
        start_date_obj = ensure_datetime_utc(start_date) if start_date else None
        end_date_obj = ensure_datetime_utc(end_date) if end_date else None

        filtered = []
        for item in items:
            converted_item = convert_datetime_fields(item)
            if start_date_obj and item["updated_datetime"] < start_date_obj:
                continue
            if end_date_obj and item["updated_datetime"] > end_date_obj:
                continue
            filtered.append(converted_item)

        return filtered
