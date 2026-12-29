"""Smartsheet destination: append rows to an existing sheet."""

import datetime
import re
from decimal import Decimal
from typing import Any, Mapping, TypedDict

import dlt
import smartsheet
from dlt.common.destination.exceptions import DestinationTerminalException
from dlt.common.storages.exceptions import CurrentLoadPackageStateNotAvailable
from dlt.common.storages.load_package import destination_state
from smartsheet.models.enums import ColumnType

UNSUPPORTED_COLUMN_TYPES = frozenset(
    {ColumnType.MULTI_CONTACT_LIST, ColumnType.MULTI_PICKLIST}
)

_COLUMNS_STATE_KEY = "smartsheet_columns"
_MAX_EXACT_INTEGER = 9007199254740992
_MAX_CELL_TEXT_LENGTH = 4000
_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
_ISO_DATETIME = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}"
    r"(?::\d{2}(?:[.,]\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?"
)
_standalone_columns: dict[int, dict[str, "ColumnSpec"]] = {}


class ColumnSpec(TypedDict):
    id: int
    title: str
    type: str | None


def _column_cache() -> dict[int, dict[str, ColumnSpec]]:
    """Return the per-load column cache, or a process-local one outside dlt."""
    try:
        return destination_state().setdefault(_COLUMNS_STATE_KEY, {})
    except CurrentLoadPackageStateNotAvailable:
        return _standalone_columns


def _sheet_columns(client, sheet_id: int) -> dict[str, ColumnSpec]:
    """Return the sheet's columns by title, refusing duplicates and empty sheets."""
    result = client.Sheets.get_columns(sheet_id, include_all=True)
    columns: dict[str, ColumnSpec] = {}
    for column in result.data:
        title = column.title or ""
        if title in columns:
            raise DestinationTerminalException(
                f"Smartsheet sheet {sheet_id} has duplicate column title {title!r}; "
                "rename it before loading."
            )
        column_type = column.type.value
        columns[title] = {
            "id": column.id,
            "title": title,
            "type": column_type.name if column_type is not None else None,
        }
    if not columns:
        raise DestinationTerminalException(
            f"Smartsheet sheet {sheet_id} has no columns; add columns before loading."
        )
    return columns


def _columns_for(client, sheet_id: int) -> dict[str, ColumnSpec]:
    """Read the sheet's columns once per load."""
    cache = _column_cache()
    if sheet_id not in cache:
        cache[sheet_id] = _sheet_columns(client, sheet_id)
    return cache[sheet_id]


def _match_column(columns: Mapping[str, ColumnSpec], name: str) -> ColumnSpec:
    """Match a delivered column name to a sheet column, exactly then loosely."""
    if name in columns:
        return columns[name]
    folded: dict[str, ColumnSpec] = {}
    for title, column in columns.items():
        key = title.casefold()
        if key in folded:
            raise DestinationTerminalException(
                f"Smartsheet sheet has column titles {folded[key]['title']!r} and "
                f"{title!r} that differ only by case; rename one before loading."
            )
        folded[key] = column
    if name.casefold() in folded:
        return folded[name.casefold()]
    available = ", ".join(sorted(columns))
    raise DestinationTerminalException(
        f"Smartsheet sheet has no column {name!r}. Available columns: {available}."
    )


def _ensure_supported(column: ColumnSpec) -> ColumnType | None:
    """Return the column's type, refusing types the sink cannot write."""
    type_name = column["type"]
    if type_name is None:
        return None
    column_type = ColumnType[type_name]
    if column_type in UNSUPPORTED_COLUMN_TYPES:
        raise DestinationTerminalException(
            f"Smartsheet column {column['title']!r} has unsupported type "
            f"{column_type.name}; load into a sheet without it."
        )
    return column_type


def _as_bool(value: Any, column_title: str) -> bool:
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
    raise DestinationTerminalException(
        f"Cannot write a {type(value).__name__} value to Smartsheet column "
        f"{column_title!r} of type CHECKBOX; use true or false."
    )


def _decimal_value(value: Decimal) -> int | float | str:
    """Use a number when the Decimal round-trips exactly, else keep its text."""
    if value == value.to_integral_value():
        # Smartsheet numbers are exact only within +/- 2^53.
        if abs(value) <= _MAX_EXACT_INTEGER:
            return int(value)
        return str(value)
    as_float = float(value)
    if Decimal(str(as_float)) == value:
        return as_float
    return str(value)


def _convert_value(
    column_type: ColumnType | None, value: Any, column_title: str
) -> Any:
    """Convert one value for the destination column's Smartsheet type."""
    if value is None:
        return None
    if column_type == ColumnType.DATE:
        if isinstance(value, datetime.datetime):
            value = value.date().isoformat()
        elif isinstance(value, datetime.date):
            value = value.isoformat()
        elif isinstance(value, str):
            try:
                if not _ISO_DATE.fullmatch(value):
                    raise ValueError
                datetime.date.fromisoformat(value)
            except ValueError:
                raise DestinationTerminalException(
                    f"Cannot write a text value to Smartsheet column {column_title!r} "
                    "of type DATE; use YYYY-MM-DD."
                ) from None
    elif column_type in (ColumnType.DATETIME, ColumnType.ABSTRACT_DATETIME):
        if isinstance(value, (datetime.datetime, datetime.date)):
            value = value.isoformat()
        elif isinstance(value, str):
            try:
                if not _ISO_DATETIME.fullmatch(value):
                    raise ValueError
                datetime.datetime.fromisoformat(
                    value[:-1] + "+00:00" if value.endswith("Z") else value
                )
            except ValueError:
                raise DestinationTerminalException(
                    f"Cannot write a text value to Smartsheet column {column_title!r} "
                    f"of type {column_type.name}; use an extended ISO 8601 "
                    "date and time."
                ) from None
    elif column_type == ColumnType.CHECKBOX:
        return _as_bool(value, column_title)
    elif isinstance(value, (datetime.datetime, datetime.date)):
        value = value.isoformat()
    elif isinstance(value, Decimal):
        value = _decimal_value(value)
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        if abs(value) <= _MAX_EXACT_INTEGER:
            return value
        value = str(value)
    elif isinstance(value, float):
        if not value.is_integer() or abs(value) <= _MAX_EXACT_INTEGER:
            return value
        value = str(int(value))
    if isinstance(value, str):
        # Smartsheet counts UTF-16 code units, so most emoji count as two.
        length = len(value.encode("utf-16-le", "surrogatepass")) // 2
        if length > _MAX_CELL_TEXT_LENGTH:
            raise DestinationTerminalException(
                f"Cannot write a {length}-character text value to Smartsheet "
                f"column {column_title!r}; the limit is "
                f"{_MAX_CELL_TEXT_LENGTH} characters."
            )
        return value
    raise DestinationTerminalException(
        f"Cannot write a {type(value).__name__} value to Smartsheet column "
        f"{column_title!r}."
    )


def _build_row(columns: Mapping[str, ColumnSpec], item: Mapping[str, Any]):
    """Build one Smartsheet row from a delivered item."""
    row = smartsheet.models.Row()
    row.to_bottom = True
    column_names: dict[int, str] = {}
    for name, value in item.items():
        if name == "_row_id" or name.startswith("_dlt_"):
            continue
        column = _match_column(columns, name)
        column_type = _ensure_supported(column)
        converted = _convert_value(column_type, value, column["title"])
        if converted is None:
            continue
        if column["id"] in column_names:
            raise DestinationTerminalException(
                f"Input columns {column_names[column['id']]!r} and {name!r} both map "
                f"to Smartsheet column {column['title']!r}; use one input column."
            )
        column_names[column["id"]] = name
        row.cells.append({"column_id": column["id"], "value": converted})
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
        raise DestinationTerminalException(
            f"The 'smartsheet' destination only supports append, not "
            f"{write_disposition!r}. Use '--incremental-strategy append'."
        )

    # SQL sources and `--loader-file-format parquet` deliver a RecordBatch.
    if hasattr(items, "to_pylist"):
        items = items.to_pylist()

    client = smartsheet.Smartsheet(access_token)
    client.errors_as_exceptions(True)
    try:
        sheet_id = int(table["name"])
    except (TypeError, ValueError):
        raise DestinationTerminalException(
            f"The 'smartsheet' destination table must be a numeric sheet ID; "
            f"got {table['name']!r}."
        ) from None
    columns = _columns_for(client, sheet_id)

    # Check every schema column before writing, including columns whose values
    # are null in this batch and therefore absent from its items.
    for name in table.get("columns", {}):
        if name == "_row_id" or name.startswith("_dlt_"):
            continue
        _ensure_supported(_match_column(columns, name))

    # Build every row first: an unsupported value fails before any write.
    rows = [_build_row(columns, item) for item in items]
    if rows:
        client.Sheets.add_rows(sheet_id, rows)
