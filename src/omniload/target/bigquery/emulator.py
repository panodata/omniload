"""BigQuery destination backed by the goccy BigQuery emulator."""

from urllib.parse import parse_qs, urlparse

import dlt

from omniload.error import ValidationError
from omniload.model import LoaderFileFormat
from omniload.target.bigquery import BigQueryDestination, _validate_staging_bucket
from omniload.util.bigquery import (
    emulator_credentials,
    ensure_emulator_compatibility,
    mark_emulator_destination,
)


def _refuse_staging(staging_bucket: str) -> None:
    """Refuse GCS staging buckets while emulator mode is active."""
    _validate_staging_bucket(staging_bucket)
    raise ValueError(
        "The BigQuery emulator does not support GCS staging buckets; omit "
        "'--staging-bucket' or unset BIGQUERY_EMULATOR_HOST."
    )


class BigQueryEmulatorDestination(BigQueryDestination):
    """BigQuery destination using anonymous credentials against the emulator."""

    def supports_merge(self) -> bool:
        """Return False because emulator merge can delete rows outside the batch."""
        return False

    def resolve_loader_file_format(
        self, loader_file_format: LoaderFileFormat | None
    ) -> LoaderFileFormat:
        """Require JSONL because the emulator cannot load other loader formats."""
        if loader_file_format not in (None, LoaderFileFormat.jsonl):
            raise ValidationError(
                "The BigQuery emulator loads JSONL files only; omit "
                "'--loader-file-format' or pass 'jsonl', or unset "
                "BIGQUERY_EMULATOR_HOST."
            )
        return LoaderFileFormat.jsonl

    def dlt_dest(self, uri: str, **kwargs):
        staging_bucket = kwargs.get("staging_bucket", None)
        if staging_bucket:
            _refuse_staging(staging_bucket)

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

        ensure_emulator_compatibility()
        credentials = emulator_credentials(project_id)
        # The emulator does not support sessions or multi-statement transactions.
        kwargs.setdefault("use_transactions_for_sql_jobs", False)
        destination = dlt.destinations.bigquery(
            credentials=credentials,  # type: ignore
            location=location,  # type: ignore
            project_id=project_id,
            **kwargs,
        )
        return mark_emulator_destination(destination)

    def dlt_run_params(self, uri: str, table: str, **kwargs) -> dict:
        staging_bucket = kwargs.get("staging_bucket", None)
        if staging_bucket:
            _refuse_staging(staging_bucket)
        return super().dlt_run_params(uri, table, **kwargs)
