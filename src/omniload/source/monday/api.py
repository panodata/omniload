from urllib.parse import parse_qs, urlparse

from dlt.extract.exceptions import ResourcesNotFoundError

from omniload.error import MissingValueError, UnsupportedResourceError, ValidationError


class MondaySource:
    def handles_incrementality(self) -> bool:
        return True

    def dlt_source(self, uri: str, table: str, **kwargs):
        if kwargs.get("incremental_key") or kwargs.get("requested_incremental_key"):
            raise ValueError(
                "Monday takes care of incrementality on its own, you should not provide incremental_key"
            )

        parsed_uri = urlparse(uri)
        query_params = parse_qs(parsed_uri.query)
        api_token = query_params.get("api_token")

        if api_token is None:
            raise MissingValueError("api_token", "Monday")

        parts = table.replace(" ", "").split(":")
        table_name = parts[0]
        params = parts[1:]

        # Get interval_start and interval_end from kwargs (command line args)
        interval_start = kwargs.get("interval_start")
        interval_end = kwargs.get("interval_end")

        if (interval_start or interval_end) and table_name not in {"boards", "updates"}:
            raise ValidationError(
                f"Monday table '{table_name}' does not support --interval-start/--interval-end; "
                "only merge tables accept an interval: boards, updates."
            )

        def format_bound(value):
            if value is None:
                return None
            if (
                value.hour == 0
                and value.minute == 0
                and value.second == 0
                and value.microsecond == 0
            ):
                return value.strftime("%Y-%m-%d")
            return value.isoformat()

        start_date = format_bound(interval_start)
        end_date = format_bound(interval_end)

        from omniload.source.monday.adapter import monday_source

        try:
            return monday_source(
                api_token=api_token[0],
                params=params,
                start_date=start_date,
                end_date=end_date,
            ).with_resources(table_name)
        except ResourcesNotFoundError:
            raise UnsupportedResourceError(table_name, "Monday")
