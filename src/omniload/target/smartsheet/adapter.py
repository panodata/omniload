"""Smartsheet destination: append rows to an existing sheet."""

import datetime
from typing import Any, Mapping

import dlt
import smartsheet
from smartsheet.models import Column
from smartsheet.models.enums import ColumnType

UNSUPPORTED_COLUMN_TYPES = frozenset(
    {ColumnType.MULTI_CONTACT_LIST, ColumnType.MULTI_PICKLIST}
)


def _sheet_columns(client, sheet_id: int) -> dict[str, Column]:
    """Return the sheet's columns by title, refusing duplicates and empty sheets."""
    sheet = client.Sheets.get_sheet(sheet_id)
    columns: dict[str, Column] = {}
    for column in sheet.columns:
        title = column.title or ""
        if title in columns:
            raise ValueError(
                f"Smartsheet sheet {sheet_id} has duplicate column title {title!r}; "
                "rename it before loading."
            )
        columns[title] = column
    if not columns:
        raise ValueError(
            f"Smartsheet sheet {sheet_id} has no columns; add columns before loading."
        )
    return columns


def _match_column(columns: Mapping[str, Column], name: str) -> Column:
    """Match a delivered column name to a sheet column, exactly then loosely."""
    if name in columns:
        return columns[name]
    folded = {title.casefold(): column for title, column in columns.items()}
    if name.casefold() in folded:
        return folded[name.casefold()]
    available = ", ".join(sorted(columns))
    raise ValueError(
        f"Smartsheet sheet has no column {name!r}. Available columns: {available}."
    )


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"true", "1", "yes"}:
            return True
        if lowered in {"false", "0", "no"}:
            return False
    raise ValueError(f"Cannot write {value!r} to a CHECKBOX column; use true or false.")


def _convert_value(column_type: ColumnType, value: Any) -> Any:
    """Convert one value for the destination column's Smartsheet type."""
    if value is None:
        return None
    if column_type == ColumnType.DATE:
        if isinstance(value, datetime.datetime):
            return value.date().isoformat()
        if isinstance(value, datetime.date):
            return value.isoformat()
        return value
    if column_type in (ColumnType.DATETIME, ColumnType.ABSTRACT_DATETIME):
        if isinstance(value, (datetime.datetime, datetime.date)):
            return value.isoformat()
        return value
    if column_type == ColumnType.CHECKBOX:
        return _as_bool(value)
    return value


def _build_row(columns: Mapping[str, Column], item: Mapping[str, Any]):
    """Build one Smartsheet row from a delivered item."""
    row = smartsheet.models.Row()
    row.to_bottom = True
    for name, value in item.items():
        if name == "_row_id" or name.startswith("_dlt_"):
            continue
        column = _match_column(columns, name)
        column_type = column.type.value
        if column_type in UNSUPPORTED_COLUMN_TYPES:
            raise ValueError(
                f"Smartsheet column {column.title!r} has unsupported type "
                f"{column_type.name}; load into a sheet without it."
            )
        converted = _convert_value(column_type, value)
        if converted is None:
            continue
        row.cells.append({"column_id": column.id, "value": converted})
    return row


@dlt.destination(
    name="smartsheet",
    loader_file_format="typed-jsonl",
    batch_size=100,
    # Keep source column names verbatim so they match Smartsheet titles.
    naming_convention="direct",
)
def smartsheet_insert(items, table, access_token: str = dlt.secrets.value) -> None:
    """Append a batch of rows to the sheet named by ``table['name']``."""
    write_disposition = table.get("write_disposition") or "append"
    if isinstance(write_disposition, dict):
        write_disposition = write_disposition.get("disposition", "append")
    if write_disposition != "append":
        raise ValueError(
            f"The 'smartsheet' destination only supports append, not "
            f"{write_disposition!r}. Use '--incremental-strategy append'."
        )

    client = smartsheet.Smartsheet(access_token)
    client.errors_as_exceptions(True)
    sheet_id = int(table["name"])
    columns = _sheet_columns(client, sheet_id)

    # Build every row first: an unsupported value fails before any write.
    rows = [_build_row(columns, item) for item in items]
    if rows:
        client.Sheets.add_rows(sheet_id, rows)
