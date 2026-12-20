"""Loads organizations and other data from Snapchat Marketing API"""

from typing import Iterator

import dlt
from dlt.common.schema.typing import TColumnSchema
from dlt.common.typing import TDataItems

from omniload.util.time import ensure_datetime_utc

from .client import SnapchatAdsAPI, create_client
from .helpers import (
    fetch_account_id_resource,
    fetch_entity_stats,
    fetch_snapchat_data,
    fetch_snapchat_data_with_params,
    fetch_with_paginate_account_id,
    get_account_ids,
    paginate,
)
from .settings import STATS_METRICS_COLUMNS, STATS_PRIMARY_KEY

BASE_URL = "https://adsapi.snapchat.com/v1"
EARLY_START = "1970-01-01T00:00:00.000Z"


def _bound_moment(value, end: bool = False):
    """Return a UTC bound, expanding a date-only end to the whole day."""
    if value in (None, ""):
        return None
    moment = ensure_datetime_utc(value)
    if end and moment.time().isoformat() == "00:00:00":
        moment = moment.end_of("day")
    return moment.in_timezone("UTC")


def _interval_bound(value, end: bool = False) -> str | None:
    """Normalize an interval boundary to the ISO timestamp shape Snapchat returns."""
    moment = _bound_moment(value, end=end)
    if moment is None:
        return None
    # Snapchat returns millisecond timestamps; dlt compares them as text, so a
    # bound without milliseconds sorts after the first second of the interval.
    return moment.format("YYYY-MM-DDTHH:mm:ss.SSS[Z]")


def _api_time_bound(value, end: bool = False) -> str | None:
    """Format an interval boundary for Snapchat's UTC query parameters."""
    moment = _bound_moment(value, end=end)
    if moment is None:
        return None
    return moment.format("YYYY-MM-DDTHH:mm:ss")


def _incremental_bounds(start_date, end_date) -> tuple[str | None, str | None]:
    """Return the dlt incremental bounds for a run's optional interval."""
    start = _interval_bound(start_date)
    end = _interval_bound(end_date, end=True)
    if end is not None and start is None:
        start = EARLY_START
    return start, end


@dlt.source(name="snapchat_ads", max_table_nesting=0)
def snapchat_ads_source(
    refresh_token: str = dlt.secrets.value,
    client_id: str = dlt.secrets.value,
    client_secret: str = dlt.secrets.value,
    organization_id: str | None = None,
    ad_account_id: list[str] | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    stats_config: dict | None = None,
):
    """Returns a list of resources to load data from Snapchat Marketing API.

    Args:
        refresh_token (str): OAuth refresh token for Snapchat Marketing API
        client_id (str): OAuth client ID
        client_secret (str): OAuth client secret
        organization_id (str): Organization ID (optional for organizations table, required for others)
        ad_account_id (list[str]): Ad Account IDs (optional, used to filter resources by ad accounts)
        start_date (str): Optional lower bound for incremental and stats ranges
        end_date (str): Optional upper bound for incremental and stats ranges

    Returns:
        tuple: A tuple of three DltResource objects (organizations, fundingsources, billingcenters)
    """
    api = SnapchatAdsAPI(
        refresh_token=refresh_token, client_id=client_id, client_secret=client_secret
    )
    start_value, end_value = _incremental_bounds(start_date, end_date)
    interval_load = bool(start_date or end_date)

    @dlt.resource(primary_key="id", write_disposition="merge")
    def organizations(
        updated_at=dlt.sources.incremental(
            "updated_at",
            initial_value=start_value,
            end_value=end_value,
            range_start="closed",
            range_end="closed",
        ),
    ) -> Iterator[TDataItems]:
        """Fetch all organizations for the authenticated user."""
        url = f"{BASE_URL}/me/organizations"
        yield from fetch_snapchat_data(api, url, "organizations", "organization")

    @dlt.resource(primary_key="id", write_disposition="merge")
    def fundingsources(
        updated_at=dlt.sources.incremental(
            "updated_at",
            initial_value=start_value,
            end_value=end_value,
            range_start="closed",
            range_end="closed",
        ),
    ) -> Iterator[TDataItems]:
        """Fetch all funding sources for the organization."""
        if not organization_id:
            raise ValueError("organization_id is required for fundingsources")

        url = f"{BASE_URL}/organizations/{organization_id}/fundingsources"
        yield from fetch_snapchat_data(api, url, "fundingsources", "fundingsource")

    @dlt.resource(primary_key="id", write_disposition="merge")
    def billingcenters(
        updated_at=dlt.sources.incremental(
            "updated_at",
            initial_value=start_value,
            end_value=end_value,
            range_start="closed",
            range_end="closed",
        ),
    ) -> Iterator[TDataItems]:
        """Fetch all billing centers for the organization."""
        if not organization_id:
            raise ValueError("organization_id is required for billingcenters")

        url = f"{BASE_URL}/organizations/{organization_id}/billingcenters"
        yield from fetch_snapchat_data(api, url, "billingcenters", "billingcenter")

    @dlt.resource(primary_key="id", write_disposition="merge")
    def adaccounts(
        updated_at=dlt.sources.incremental(
            "updated_at",
            initial_value=start_value,
            end_value=end_value,
            range_start="closed",
            range_end="closed",
        ),
    ) -> Iterator[TDataItems]:
        """Fetch all ad accounts for the organization."""
        if not organization_id:
            raise ValueError("organization_id is required for adaccounts")

        url = f"{BASE_URL}/organizations/{organization_id}/adaccounts"
        yield from fetch_snapchat_data(api, url, "adaccounts", "adaccount")

    @dlt.resource(primary_key="id", write_disposition="merge")
    def invoices(
        last_modified=dlt.sources.incremental(
            "last_modified",
            initial_value=start_value,
            end_value=end_value,
            range_start="closed",
            range_end="closed",
        ),
    ) -> Iterator[TDataItems]:
        """Fetch all invoices for a specific ad account or all ad accounts.

        If ad_account_id is provided, fetch invoices only for that account.
        If ad_account_id is None, fetch all ad accounts first and then get invoices for each.
        """
        # Accounts are selected without the invoice interval: an unchanged
        # account can still have invoices in the requested range.
        account_ids = get_account_ids(
            api, ad_account_id, organization_id, BASE_URL, "invoices"
        )
        for account_id in account_ids:
            invoices_url = f"{BASE_URL}/adaccounts/{account_id}/invoices"
            yield from fetch_snapchat_data(api, invoices_url, "invoices", "invoice")

    @dlt.resource(
        write_disposition="merge" if interval_load else "replace",
        primary_key=["id"] if interval_load else [],
    )
    def transactions() -> Iterator[TDataItems]:
        """Fetch all transactions for the organization.

        An interval filters the API response and merges by id, so rows outside
        the interval stay in the table; a full load replaces the table.
        """
        if not organization_id:
            raise ValueError("organization_id is required for transactions")

        url = f"{BASE_URL}/organizations/{organization_id}/transactions"

        # Build query parameters for API-side filtering
        params = {}
        if start_date:
            params["start_time"] = _api_time_bound(start_date)

        if end_date:
            params["end_time"] = _api_time_bound(end_date, end=True)

        yield from fetch_snapchat_data_with_params(
            api, url, "transactions", "transaction", params
        )

    @dlt.resource(write_disposition="replace")
    def members() -> Iterator[TDataItems]:
        """Fetch all members of the organization."""
        if not organization_id:
            raise ValueError("organization_id is required for members")

        url = f"{BASE_URL}/organizations/{organization_id}/members"
        # Members API doesn't return updated_at in response, so we can't filter by date
        yield from fetch_snapchat_data(api, url, "members", "member")

    @dlt.resource(write_disposition="replace")
    def roles() -> Iterator[TDataItems]:
        """Fetch all roles for the organization with pagination."""
        if not organization_id:
            raise ValueError("organization_id is required for roles")

        url = f"{BASE_URL}/organizations/{organization_id}/roles"
        client = create_client()
        headers = api.get_headers()

        for result in paginate(client, headers, url, page_size=1000):
            items_data = result.get("roles", [])

            for item in items_data:
                if item.get("sub_request_status", "").upper() == "SUCCESS":
                    data = item.get("role", {})
                    if data:
                        yield data

    @dlt.resource(primary_key="id", write_disposition="merge", max_table_nesting=0)
    def campaigns(
        updated_at=dlt.sources.incremental(
            "updated_at",
            initial_value=start_value,
            end_value=end_value,
            range_start="closed",
            range_end="closed",
        ),
    ) -> Iterator[TDataItems]:
        """Fetch all campaigns for a specific ad account or all ad accounts.

        If ad_account_id is provided, fetch campaigns only for that account.
        If ad_account_id is None, fetch all ad accounts first and then get campaigns for each.
        """
        yield from fetch_with_paginate_account_id(
            api=api,
            ad_account_id=ad_account_id,
            organization_id=organization_id,
            base_url=BASE_URL,
            resource_name="campaigns",
            item_key="campaign",
        )

    @dlt.resource(primary_key="id", write_disposition="merge", max_table_nesting=0)
    def adsquads(
        updated_at=dlt.sources.incremental(
            "updated_at",
            initial_value=start_value,
            end_value=end_value,
            range_start="closed",
            range_end="closed",
        ),
    ) -> Iterator[TDataItems]:
        """Fetch all ad squads for a specific ad account or all ad accounts.

        If ad_account_id is provided, fetch ad squads only for that account.
        If ad_account_id is None, fetch all ad accounts first and then get ad squads for each.
        """
        yield from fetch_with_paginate_account_id(
            api=api,
            ad_account_id=ad_account_id,
            organization_id=organization_id,
            base_url=BASE_URL,
            resource_name="adsquads",
            item_key="adsquad",
        )

    @dlt.resource(primary_key="id", write_disposition="merge", max_table_nesting=0)
    def ads(
        updated_at=dlt.sources.incremental(
            "updated_at",
            initial_value=start_value,
            end_value=end_value,
            range_start="closed",
            range_end="closed",
        ),
    ) -> Iterator[TDataItems]:
        """Fetch all ads for a specific ad account or all ad accounts.

        If ad_account_id is provided, fetch ads only for that account.
        If ad_account_id is None, fetch all ad accounts first and then get ads for each.
        """
        yield from fetch_with_paginate_account_id(
            api=api,
            ad_account_id=ad_account_id,
            organization_id=organization_id,
            base_url=BASE_URL,
            resource_name="ads",
            item_key="ad",
        )

    @dlt.resource(primary_key="id", write_disposition="merge")
    def event_details(
        updated_at=dlt.sources.incremental(
            "updated_at",
            initial_value=start_value,
            end_value=end_value,
            range_start="closed",
            range_end="closed",
        ),
    ) -> Iterator[TDataItems]:
        """Fetch all event details for a specific ad account or all ad accounts.

        If ad_account_id is provided, fetch event details only for that account.
        If ad_account_id is None, fetch all ad accounts first and then get event details for each.
        """
        yield from fetch_account_id_resource(
            api=api,
            ad_account_id=ad_account_id,
            organization_id=organization_id,
            base_url=BASE_URL,
            resource_name="event_details",
            item_key="event_detail",
        )

    @dlt.resource(primary_key="id", write_disposition="merge", max_table_nesting=0)
    def creatives(
        updated_at=dlt.sources.incremental(
            "updated_at",
            initial_value=start_value,
            end_value=end_value,
            range_start="closed",
            range_end="closed",
        ),
    ) -> Iterator[TDataItems]:
        """Fetch all creatives for a specific ad account or all ad accounts.

        If ad_account_id is provided, fetch creatives only for that account.
        If ad_account_id is None, fetch all ad accounts first and then get creatives for each.
        """
        yield from fetch_with_paginate_account_id(
            api=api,
            ad_account_id=ad_account_id,
            organization_id=organization_id,
            base_url=BASE_URL,
            resource_name="creatives",
            item_key="creative",
        )

    @dlt.resource(primary_key="id", write_disposition="merge", max_table_nesting=0)
    def segments(
        updated_at=dlt.sources.incremental(
            "updated_at",
            initial_value=start_value,
            end_value=end_value,
            range_start="closed",
            range_end="closed",
        ),
    ) -> Iterator[TDataItems]:
        """Fetch all audience segments for a specific ad account or all ad accounts.

        If ad_account_id is provided, fetch segments only for that account.
        If ad_account_id is None, fetch all ad accounts first and then get segments for each.
        """
        yield from fetch_account_id_resource(
            api=api,
            ad_account_id=ad_account_id,
            organization_id=organization_id,
            base_url=BASE_URL,
            resource_name="segments",
            item_key="segment",
        )

    def _build_stats_params(granularity: str, fields: str) -> dict:
        """Build common stats parameters."""
        params = {
            "granularity": granularity,
            "fields": fields,
        }

        # Add date range for DAY/HOUR granularity
        if granularity in ["DAY", "HOUR"] and (start_date or end_date):
            from omniload.util.time import ensure_datetime_utc

            if start_date:
                start_dt = ensure_datetime_utc(start_date)
                params["start_time"] = start_dt.format("YYYY-MM-DDTHH:mm:ss.000")
            if end_date:
                end_dt = ensure_datetime_utc(end_date)
                # For both HOUR and DAY granularity, use ceiling to round up to next hour if needed
                if end_dt != end_dt.start_of("hour"):
                    end_dt = end_dt.add(hours=1).start_of("hour")
                params["end_time"] = end_dt.format("YYYY-MM-DDTHH:mm:ss.000")

        # Add optional parameters from stats_config
        if stats_config:
            optional_params = ["breakdown", "dimension", "pivot"]

            for param in optional_params:
                if param in stats_config:
                    params[param] = stats_config[param]

        return params

    def _create_stats_resource(entity_type: str, resource_name: str, docstring: str):
        """Factory function to create stats resources dynamically."""

        # Build columns dict with primary key fields and metrics
        columns: dict[str, TColumnSchema] = {
            "adsquad_id": {"nullable": True},
            "ad_id": {"nullable": True},
            **STATS_METRICS_COLUMNS,
        }

        @dlt.resource(
            name=resource_name,
            write_disposition="merge",
            primary_key=STATS_PRIMARY_KEY,
            max_table_nesting=0,
            columns=columns,
        )
        def stats_resource() -> Iterator[TDataItems]:
            if not stats_config:
                raise ValueError(
                    f"stats_config is required for {resource_name} resource. "
                    f"Use format: {resource_name}:GRANULARITY,field1,field2 "
                    f"Example: {resource_name}:DAY,impressions,spend"
                )

            granularity = stats_config.get("granularity")
            if not granularity:
                raise ValueError(
                    f"granularity is required in stats_config for {resource_name}"
                )

            fields = stats_config.get("fields")
            if not fields:
                raise ValueError(
                    f"fields is required in stats_config for {resource_name}"
                )

            params = _build_stats_params(granularity, fields)

            yield from fetch_entity_stats(
                api=api,
                entity_type=entity_type,
                ad_account_id=ad_account_id,
                organization_id=organization_id,
                base_url=BASE_URL,
                params=params,
                granularity=granularity,
            )

        stats_resource.__doc__ = docstring
        return stats_resource

    # Create all stats resources using the factory
    campaigns_stats = _create_stats_resource(
        "campaign",
        "campaigns_stats",
        "Fetch stats for all campaigns.\n\nFirst fetches all campaigns, then fetches stats for each campaign.",
    )

    ad_accounts_stats = _create_stats_resource(
        "adaccount",
        "ad_accounts_stats",
        "Fetch stats for all ad accounts.\n\nFetches stats for each ad account directly.",
    )

    ads_stats = _create_stats_resource(
        "ad",
        "ads_stats",
        "Fetch stats for all ads.\n\nFirst fetches all ads, then fetches stats for each ad.",
    )

    ad_squads_stats = _create_stats_resource(
        "adsquad",
        "ad_squads_stats",
        "Fetch stats for all ad squads.\n\nFirst fetches all ad squads, then fetches stats for each ad squad.",
    )

    return (
        organizations,
        fundingsources,
        billingcenters,
        adaccounts,
        invoices,
        transactions,
        members,
        roles,
        campaigns,
        adsquads,
        ads,
        event_details,
        creatives,
        segments,
        campaigns_stats,
        ad_accounts_stats,
        ads_stats,
        ad_squads_stats,
    )
