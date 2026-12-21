from datetime import datetime, timezone
from typing import Optional
from urllib.parse import parse_qs, urlparse

import dlt
from dlt.common.time import ensure_datetime_in_tz

from omniload.error import MissingValueError, UnsupportedResourceError

# Start bound for an interval that only has an end, matching the all-time default.
EARLY_START = datetime(1970, 1, 1, tzinfo=timezone.utc)


class SalesforceSource:
    def handles_incrementality(self) -> bool:
        return True

    def dlt_source(self, uri: str, table: str, **kwargs):
        if kwargs.get("incremental_key") or kwargs.get("requested_incremental_key"):
            raise ValueError(
                "Salesforce takes care of incrementality on its own, you should not provide incremental_key"
            )

        params = parse_qs(urlparse(uri).query)
        username = params.get("username", [None])[0]
        if username is None:
            raise MissingValueError("username", "Salesforce")
        password = params.get("password", [None])[0]
        if password is None:
            raise MissingValueError("password", "Salesforce")
        token = params.get("token", [None])[0]
        if token is None:
            raise MissingValueError("token", "Salesforce")
        domain = params.get("domain", [None])[0]
        if domain is None:
            raise MissingValueError("domain", "Salesforce")

        from omniload.source.salesforce.adapter import (
            salesforce_source,
            salesforce_table,
        )
        from omniload.source.salesforce.helpers.credentials import SecurityTokenAuth

        credentials = SecurityTokenAuth(
            user_name=username,
            password=password,
            security_token=token,
        )

        interval_start = kwargs.get("interval_start")
        interval_end = kwargs.get("interval_end")
        # The CLI passes naive datetimes and dlt compares them with the aware bounds.
        if interval_start is not None:
            interval_start = ensure_datetime_in_tz(interval_start)
        if interval_end is not None:
            interval_end = ensure_datetime_in_tz(interval_end)
        start_date = interval_start
        incremental: Optional[dlt.sources.incremental[object]] = None
        if interval_end is not None:
            start = interval_start or EARLY_START
            start_date = start
            # An incremental without a cursor path customizes the default
            # incremental of the sObject, here its end bound.
            incremental = dlt.sources.incremental(
                initial_value=start,
                end_value=interval_end,
            )

        source_kwargs = {
            "credentials": credentials,
            "domain": domain,
            "start_date": start_date,
            "defer_table_reflect": True,
        }
        if table == "user_role":
            source_kwargs["write_disposition"] = "replace"
        if incremental is not None:
            source_kwargs["incremental"] = incremental

        if table.startswith("custom:"):
            custom_object = table.split(":", 1)[1]
            if not custom_object:
                raise ValueError("custom object name must be specified after 'custom:'")
            if custom_object.lower() == "userrole":
                source_kwargs["write_disposition"] = "replace"
            return salesforce_table(
                sobject=custom_object,
                **source_kwargs,  # ty: ignore[invalid-argument-type]
            ).with_name("custom")

        src = salesforce_source(**source_kwargs)  # ty: ignore[invalid-argument-type]
        if table not in src.resources:
            raise UnsupportedResourceError(table, "Salesforce")

        return src.with_resources(table)
