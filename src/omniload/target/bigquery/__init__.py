import base64
import json
from typing import Any
from urllib.parse import parse_qs, urlparse

import dlt

from omniload.core.tablename import three_level
from omniload.target.model import GenericSqlDestination
from omniload.util.bigquery import (
    emulator_credentials,
    emulator_enabled,
    ensure_emulator_compatibility,
    mark_emulator_destination,
)


def _credentials_from_uri(uri: str):
    """Read service-account credentials named in a BigQuery URI, if any."""
    source_params = parse_qs(urlparse(uri).query)
    cred_path = source_params.get("credentials_path")
    credentials_base64 = source_params.get("credentials_base64")

    if cred_path:
        with open(cred_path[0], "r") as f:
            return json.load(f)
    if credentials_base64:
        return json.loads(base64.b64decode(credentials_base64[0]).decode("utf-8"))
    return None


def _validate_staging_bucket(staging_bucket: str) -> None:
    if not staging_bucket.startswith("gs://"):
        raise ValueError("Staging bucket must start with gs://")
    if emulator_enabled():
        raise ValueError(
            "The BigQuery emulator does not support GCS staging buckets; omit "
            "'--staging-bucket' or unset BIGQUERY_EMULATOR_HOST."
        )


def _staging_destination(uri: str, staging_bucket: str):
    """Build a filesystem staging destination without mutating os.environ."""
    _validate_staging_bucket(staging_bucket)

    kwargs: dict[str, Any] = {"bucket_url": staging_bucket}
    credentials = _credentials_from_uri(uri)
    if credentials is not None:
        kwargs["credentials"] = credentials
    return dlt.destinations.filesystem(**kwargs)


class BigQueryDestination(GenericSqlDestination):
    table_capability = three_level(
        "bigquery", catalog_label="project", schema_label="dataset"
    )

    def dlt_dest(self, uri: str, **kwargs):
        staging_bucket = kwargs.get("staging_bucket", None)
        if staging_bucket:
            _validate_staging_bucket(staging_bucket)

        source_fields = urlparse(uri)
        source_params = parse_qs(source_fields.query)

        location = None
        if source_params.get("location"):
            loc_params = source_params.get("location", [])
            if len(loc_params) > 1:
                raise ValueError("Only one location is allowed")
            location = loc_params[0]

        dest_table = kwargs.get("dest_table")
        parsed_table = self.parse_table(uri, dest_table) if dest_table else None
        project_id = (
            parsed_table.catalog
            if parsed_table and parsed_table.catalog
            else source_fields.hostname
        )

        is_emulator = emulator_enabled()
        if is_emulator:
            ensure_emulator_compatibility()
            credentials = emulator_credentials(project_id)
            # The emulator does not support sessions or multi-statement transactions.
            kwargs.setdefault("use_transactions_for_sql_jobs", False)
        else:
            # Following dlt's pattern (like google_analytics), we let dlt's credential resolution
            # handle defaults automatically. When credentials_path or credentials_base64 are not
            # provided, dlt will use Application Default Credentials via GcpServiceAccountCredentials.
            credentials = _credentials_from_uri(uri)

        destination = dlt.destinations.bigquery(
            credentials=credentials,  # type: ignore
            location=location,  # type: ignore
            project_id=project_id,
            **kwargs,
        )
        if is_emulator:
            mark_emulator_destination(destination)
        return destination

    def dlt_run_params(self, uri: str, table: str, **kwargs) -> dict:
        res = super().dlt_run_params(uri, table, **kwargs)

        staging_bucket = kwargs.get("staging_bucket", None)
        if staging_bucket:
            res["staging"] = _staging_destination(uri, staging_bucket)

        return res

    def post_load(self):
        pass
