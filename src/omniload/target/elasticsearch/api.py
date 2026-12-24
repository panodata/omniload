from omniload.core.tablename import opaque
from omniload.util.network import host_for_url
from omniload.util.uri import boolean_option


class ElasticsearchDestination:
    table_capability = opaque("elasticsearch", table_label="index")

    def dlt_dest(self, uri: str, **kwargs):
        from urllib.parse import urlparse

        parsed_uri = urlparse(uri)

        # The sink reads this option only when it loads. Check it here too, so that a
        # bad value fails before the source is read, and under `--dry-run`.
        boolean_option(parsed_uri.query, "secure", default=True, side="destination")

        # Extract connection details from URI
        scheme = parsed_uri.scheme or "http"
        host = parsed_uri.hostname or "localhost"
        port = parsed_uri.port or 9200
        username = parsed_uri.username
        password = parsed_uri.password

        # Build connection string, bracketing an IPv6 host for the URL parser.
        authority = f"{host_for_url(host)}:{port}"
        if username and password:
            connection_string = f"{scheme}://{username}:{password}@{authority}"
        else:
            connection_string = f"{scheme}://{authority}"

        # Add query parameters if any
        if parsed_uri.query:
            connection_string += f"?{parsed_uri.query}"
        from omniload.target.elasticsearch.adapter import elasticsearch_insert

        return elasticsearch_insert(connection_string=connection_string)

    def dlt_run_params(self, uri: str, table: str, **kwargs) -> dict:
        parsed_table = self.table_capability.parse(table)
        return {
            "table_name": parsed_table.table,
        }

    def supports_merge(self) -> bool:
        """Return ``False``: merge and delete+insert are not implemented yet.

        ``run_ingest`` refuses a run whose effective write disposition merges
        before loading, rather than silently appending or merging partially.
        """
        return False

    def full_refresh_refusal(self) -> str:
        """Refuse ``--full-refresh``, which the custom sink cannot implement."""
        return (
            "The 'elasticsearch' destination cannot run with '--full-refresh': "
            "the sink cannot drop the index, so the run would append another copy "
            "of the data. Use '--incremental-strategy replace' instead."
        )

    def post_load(self):
        pass
