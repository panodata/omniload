from urllib.parse import parse_qs, urlparse

from dlt.extract.exceptions import ResourcesNotFoundError

from omniload.error import MissingValueError, UnsupportedResourceError, ValidationError
from omniload.source.mailchimp.settings import MERGE_ENDPOINTS


class MailchimpSource:
    def handles_incrementality(self) -> bool:
        return True

    def dlt_source(self, uri: str, table: str, **kwargs):
        if kwargs.get("incremental_key") or kwargs.get("requested_incremental_key"):
            raise ValueError(
                "Mailchimp takes care of incrementality on its own, you should not provide incremental_key"
            )

        parsed_uri = urlparse(uri)
        query_params = parse_qs(parsed_uri.query)
        api_key = query_params.get("api_key")
        server = query_params.get("server")

        if api_key is None:
            raise MissingValueError("api_key", "Mailchimp")
        if server is None:
            raise MissingValueError("server", "Mailchimp")

        interval_start = kwargs.get("interval_start")
        interval_end = kwargs.get("interval_end")
        merge_resources = {endpoint[0] for endpoint in MERGE_ENDPOINTS}
        if (interval_start or interval_end) and table not in merge_resources:
            raise ValidationError(
                f"Mailchimp table '{table}' does not support --interval-start/--interval-end; "
                f"only merge resources accept an interval: {', '.join(sorted(merge_resources))}."
            )

        from omniload.source.mailchimp.adapter import mailchimp_source

        try:
            return mailchimp_source(
                api_key=api_key[0],
                server=server[0],
                start_date=interval_start,
                end_date=interval_end,
            ).with_resources(table)
        except ResourcesNotFoundError:
            raise UnsupportedResourceError(table, "Mailchimp")
