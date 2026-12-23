from urllib.parse import parse_qs, urlparse

from omniload.core.tablename import opaque
from omniload.error import ValidationError


def _numeric_sheet_id(table: str) -> str:
    if not table.isdecimal():
        raise ValidationError(
            f"The 'smartsheet' destination table must be a numeric sheet ID; "
            f"got {table!r}."
        )
    return table


class SmartsheetDestination:
    """Append rows to an existing Smartsheet sheet."""

    table_capability = opaque("smartsheet", table_label="sheet_id")
    # A defaulted --dest-table would reuse the source sheet ID and append the
    # sheet into itself.
    requires_explicit_table = True

    def dlt_dest(self, uri: str, **kwargs):
        dest_table = kwargs.get("dest_table")
        if dest_table is not None:
            _numeric_sheet_id(str(dest_table))
        source_fields = parse_qs(urlparse(uri).query)
        access_token = source_fields.get("access_token")
        if not access_token:
            raise ValueError(
                "access_token in the URI is required to connect to Smartsheet"
            )

        from omniload.target.smartsheet.adapter import smartsheet_insert

        return smartsheet_insert(access_token=access_token[0])

    def dlt_run_params(self, uri: str, table: str, **kwargs) -> dict:
        parsed = self.table_capability.parse(table)
        return {"table_name": _numeric_sheet_id(parsed.table)}

    def supports_merge(self) -> bool:
        """Return ``False``: merge and delete+insert are not implemented yet."""
        return False

    def supports_replace(self) -> bool:
        """Return ``False``: replace needs delete semantics not implemented yet."""
        return False

    def supports_multiple_tables(self) -> bool:
        """Return ``False``: one destination table names one sheet."""
        return False

    def full_refresh_refusal(self) -> str:
        """Refuse ``--full-refresh``: the sink cannot drop a sheet."""
        return (
            "The 'smartsheet' destination cannot run with '--full-refresh': "
            "the sink appends to an existing sheet and cannot drop it. "
            "Use '--incremental-strategy append' instead."
        )

    def post_load(self) -> None:
        pass
