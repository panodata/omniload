"""SQL source backend that reads through arrow-odbc (Arrow straight from ODBC).

Registered with dlt as the ``arrow_odbc`` table-loader backend, next to
``adbcbridge``. SQLAlchemy reflects the table and builds the query, incremental
cursor and all; `arrow-odbc`_ runs it through the database's ODBC driver and
yields Arrow record batches. A generic ODBC reader knows nothing about dlt or
about the database behind the driver, so the loader owes it three things:

1. **Bound parameters.** The query is compiled with ``?`` placeholders and its
   values are passed beside it, in placeholder order. arrow-odbc binds every
   parameter as text, so each value is rendered to the one form the databases
   read the same way, and timestamps as UTC without an offset.
2. **The ODBC connection string**, derived from the source URI (see
   :mod:`omniload.source.sql_database.odbc`) or given with ``--sql-odbc-uri``.
3. **The types dlt reflected.** Each batch takes the reflected column names and is
   cast to dlt's column hints, so the incremental cursor compares like with like.

Instants are UTC at every step, which each database family reaches differently:

- PostgreSQL and CrateDB: psqlodbc returns ``timestamptz`` as naive wall time in the
  session's zone, so the session is put in UTC before the read and the naive values
  are marked UTC.
- Microsoft SQL Server: ``datetimeoffset`` arrives as text with its offset, and a
  parameter without an offset reads as ``+00:00`` whatever the server's zone, so the
  session needs nothing.
- Any other family gets no session statement. A zone-aware column that arrives
  without its zone is refused there, since nothing says which zone it is in.

.. _arrow-odbc: https://github.com/pacman82/arrow-odbc-py
"""

from __future__ import annotations

import copy
import datetime as dt
import os
import typing as t
from collections.abc import Iterator
from decimal import Decimal

import pyarrow as pa
import pyarrow.compute as pc
import sqlalchemy as sa
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.libs.pyarrow import (
    PyToArrowConversionException,
    cast_arrow_as_columns_schema,
)
from dlt.sources.sql_database.helpers import (
    BaseTableLoader,
    register_table_loader_backend,
)

from omniload.error import ValidationError
from omniload.source.sql_database.odbc import (
    family_of_dialect,
    looks_like_missing_driver,
    missing_driver_error,
    odbc_uri_from_url,
)

BACKEND_NAME = "arrow_odbc"

#: Statements that put a session in UTC. A family listed here returns zone-aware
#: columns as naive values in the session's zone.
UTC_SESSION = {
    "postgresql": "SET TIME ZONE 'UTC'",
    "cratedb": "SET TIME ZONE 'UTC'",
}

#: Largest value of a text or binary column, in bytes. ODBC reads into buffers sized
#: before the first row, so a column without a declared length needs a limit.
MAX_TEXT_SIZE_VARIABLE = "OMNILOAD_ARROW_ODBC_MAX_TEXT_SIZE"
MAX_BINARY_SIZE_VARIABLE = "OMNILOAD_ARROW_ODBC_MAX_BINARY_SIZE"
DEFAULT_MAX_VALUE_SIZE = 1024 * 1024

#: Read buffer. arrow-odbc's own default of 512 MiB is allocated twice, and at
#: omniload's page size a single text column is enough to fill it.
MAX_BYTES_PER_BATCH = 128 * 1024 * 1024

#: Zone-aware types whose class does not say so in `timezone`.
ZONE_AWARE_TYPES = ("DATETIMEOFFSET", "TIMESTAMP_LTZ", "TIMESTAMP_TZ")

_registered = False


def register() -> None:
    """Register the ``arrow_odbc`` backend with dlt (idempotent).

    Imports arrow-odbc lazily, so the optional dependency is only required when the
    backend is actually selected.
    """
    global _registered
    try:
        import arrow_odbc  # noqa: F401
    except (ImportError, OSError) as exc:
        # The package loads the driver manager's library on import, and a host
        # without one answers with an OSError.
        raise ValidationError(
            "The 'arrow_odbc' SQL backend needs the arrow-odbc package and an ODBC "
            f"driver manager: pip install 'omniload[arrow-odbc]' ({exc})"
        ) from exc
    if not _registered:
        register_table_loader_backend(BACKEND_NAME, ArrowOdbcTableLoader)
        _registered = True


class ArrowOdbcTableLoader(BaseTableLoader):
    """dlt table loader that executes the query through arrow-odbc."""

    def load_rows(
        self, backend_kwargs: dict[str, t.Any] | None = None
    ) -> Iterator[t.Any]:
        import arrow_odbc

        options = dict(backend_kwargs or {})
        family = family_of_dialect(self.engine.dialect.name)
        text_size = _size_limit(MAX_TEXT_SIZE_VARIABLE)
        binary_size = _size_limit(MAX_BINARY_SIZE_VARIABLE)
        odbc_uri = options.pop("odbc_uri", None) or odbc_uri_from_url(
            self.engine.url, BACKEND_NAME, text_cap=text_size
        )
        query = t.cast("sa.Select[t.Any]", self.make_query())
        columns = list(query.selected_columns)
        sql, parameters = compile_with_parameters(query, self.engine.dialect)

        read: dict[str, t.Any] = {
            "parameters": parameters,
            "max_text_size": text_size,
            "max_binary_size": binary_size,
            # A row has to fit whatever its columns hold, at two bytes per unit of text
            # where the driver hands over UTF-16.
            "max_bytes_per_batch": max(
                MAX_BYTES_PER_BATCH,
                len(columns) * (2 * max(text_size, binary_size) + 1024),
            ),
            "map_schema": _without_loss,
        }
        if self.chunk_size:
            read["batch_size"] = int(self.chunk_size)
        if not all(value is None or value.isascii() for value in parameters):
            # Bound as narrow text, a character outside the server's code page turns
            # into another one and the comparison is silently wrong.
            read["payload_text_encoding"] = arrow_odbc.TextEncoding.UTF16
        read.update(options)

        try:
            conn = arrow_odbc.connect(odbc_uri)
        except Exception as exc:
            if not looks_like_missing_driver(exc):
                raise
            raise missing_driver_error(exc, family) from exc
        reader = None
        try:
            _set_up_session(conn, family)
            reader = conn.read_arrow_batches(sql, **read)
            for batch in reader:
                if batch.num_rows:
                    yield self._as_reflected(batch, columns, family)
        except arrow_odbc.Error as exc:
            if "too large to be written into the allocated buffer" not in str(exc):
                raise
            raise ValidationError(
                f"Table '{self.table.name}' holds a value larger than its read buffer. "
                f"Text columns are read up to {text_size} bytes and binary columns up "
                f"to {binary_size}: raise {MAX_TEXT_SIZE_VARIABLE} or "
                f"{MAX_BINARY_SIZE_VARIABLE}, or, with --sql-odbc-uri, the driver's own "
                f"size options. '--sql-backend pyarrow' has no such limit. ({exc})"
            ) from exc
        finally:
            # arrow-odbc has no `close()`: dropping the references frees the handles.
            del reader, conn

    def _as_reflected(
        self,
        batch: pa.RecordBatch,
        columns: list[sa.ColumnElement[t.Any]],
        family: str | None,
    ) -> pa.RecordBatch:
        """Give a batch the reflected column names and the types dlt expects.

        Columns are matched by position, since some drivers report names in another
        case than SQLAlchemy reflects them. A column dlt has no type for, as all of
        them under ``--sql-reflection-level minimal``, keeps the driver's type.
        """
        if batch.num_columns != len(columns):
            raise ValidationError(
                f"The ODBC driver returned {batch.num_columns} columns for table "
                f"'{self.table.name}', and the query selects {len(columns)}."
            )
        arrays, fields = [], []
        for column, array, field in zip(columns, batch.columns, batch.schema):
            name = str(column.name)
            try:
                array = _normalize(array, column, family)
                field = pa.field(name, array.type, nullable=field.nullable)
                hint = self.columns.get(name)
                if hint and hint.get("data_type"):
                    cast = cast_arrow_as_columns_schema(
                        pa.RecordBatch.from_arrays([array], schema=pa.schema([field])),
                        {name: hint},
                        DestinationCapabilitiesContext.generic_capabilities(),
                        "UTC",
                    )
                    array, field = cast.column(0), cast.schema.field(0)
            except (PyToArrowConversionException, pa.ArrowException, ValueError) as exc:
                if isinstance(exc, ValidationError):
                    raise
                raise ValidationError(
                    f"Column '{name}' arrived from the ODBC driver as {array.type}, "
                    f"which does not convert to its reflected type {column.type!r}: "
                    f"{exc}. Read the table with '--sql-backend pyarrow'."
                ) from exc
            arrays.append(array)
            fields.append(field)
        return pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields))


def compile_with_parameters(
    query: sa.Select[t.Any], dialect: sa.Dialect
) -> tuple[str, list[str | None]]:
    """Compile a query with ``?`` placeholders, and its values in their order.

    The engine's dialect is copied rather than built anew, because it knows the
    server's version, which decides how a limit is written. What the original made for
    its own parameter style does not go along: its identifier preparer and its cached
    literal renderers double every ``%``.
    """
    dialect = copy.copy(dialect)
    dialect.paramstyle = "qmark"
    dialect.positional = True
    dialect.identifier_preparer = dialect.preparer(dialect)
    dialect.__dict__.pop("_type_memos", None)
    compiled = query.compile(
        dialect=dialect, compile_kwargs={"render_postcompile": True}
    )
    # `positiontup` carries the names as they are, `params` the escaped ones.
    values = compiled.construct_params(escape_names=False)
    names = compiled.positiontup or []
    return str(compiled), [_render_parameter(values[name]) for name in names]


def _render_parameter(value: t.Any) -> str | None:
    """Render a bound value as the text arrow-odbc sends.

    Timestamps take the ISO 8601 ``T`` form, which SQL Server reads the same way under
    every login language, and three fractional digits unless the value needs six: its
    ``datetime`` type holds no more than three and rejects a longer string.
    """
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(dt.timezone.utc).replace(tzinfo=None)
        return value.isoformat(timespec=_timespec(value))
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, dt.time):
        return value.replace(tzinfo=None).isoformat(timespec=_timespec(value))
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, (int, float)):
        return str(value)
    raise ValidationError(
        f"The 'arrow_odbc' SQL backend cannot pass a {type(value).__name__} value to "
        "the database. Read the table with '--sql-backend pyarrow'."
    )


def _timespec(value: dt.datetime | dt.time) -> str:
    return "microseconds" if value.microsecond % 1000 else "milliseconds"


def _size_limit(variable: str) -> int:
    text = os.environ.get(variable)
    if not text:
        return DEFAULT_MAX_VALUE_SIZE
    if not (text.isascii() and text.isdigit() and int(text)):
        raise ValidationError(f"{variable} must be a positive number of bytes: {text}")
    return int(text)


def _set_up_session(conn: t.Any, family: str | None) -> None:
    """Put the session in UTC, or fail before a row is read in another zone."""
    statement = UTC_SESSION.get(family or "")
    if statement is None:
        return
    try:
        conn.execute(statement)
    except Exception as exc:
        raise ValidationError(
            f"{family}: {statement!r} failed on the ODBC connection, so time-zone-aware "
            f"columns cannot be read correctly: {exc}"
        ) from exc


def _without_loss(schema: pa.Schema) -> pa.Schema:
    """Correct the types arrow-odbc derives, where they lose or cannot hold a value.

    - psqlodbc describes a ``double precision`` in a way that reads as 32-bit. Every
      float is read in 64 bits, as dlt stores it.
    - A ``datetime2`` is given nanoseconds by default, where a year such as 9999 does
      not fit and fails the read. Microseconds are the precision of every other SQL
      backend.
    """

    def corrected(arrow_type: pa.DataType) -> pa.DataType:
        if pa.types.is_float32(arrow_type):
            return pa.float64()
        if pa.types.is_timestamp(arrow_type) and arrow_type.unit == "ns":
            return pa.timestamp("us", arrow_type.tz)
        return arrow_type

    return pa.schema([field.with_type(corrected(field.type)) for field in schema])


def _is_zone_aware(sql_type: t.Any) -> bool:
    if isinstance(sql_type, sa.Time):
        return False
    return bool(
        getattr(sql_type, "timezone", False)
        or getattr(sql_type, "local_timezone", False)
        or sql_type.__visit_name__ in ZONE_AWARE_TYPES
    )


def _normalize(
    array: pa.Array, column: sa.ColumnElement[t.Any], family: str | None
) -> pa.Array:
    """Undo what an ODBC driver does to a value before dlt's types are applied."""
    sql_type = column.type
    is_text = pa.types.is_string(array.type) or pa.types.is_large_string(array.type)
    if _is_zone_aware(sql_type):
        if is_text:
            # '2022-01-01 12:00:00.1234567 +02:00', as SQL Server's driver has it.
            for pattern in (r"(\.\d{6})\d+", r" ([+-]\d\d:\d\d)$"):
                array = pc.replace_substring_regex(  # ty: ignore[missing-attribute]
                    array, pattern, r"\1"
                )
            return array.cast(pa.timestamp("us", "UTC"))
        if pa.types.is_timestamp(array.type) and array.type.tz is None:
            if family not in UTC_SESSION:
                raise ValidationError(
                    f"Column '{column.name}' is time-zone-aware, and its ODBC driver "
                    "returned it without a zone, so its instants are unknown. Read the "
                    "table with '--sql-backend pyarrow'."
                )
            return array.cast(pa.timestamp(array.type.unit, "UTC"))
    if pa.types.is_time64(array.type) and array.type.unit == "ns":
        return array.cast(pa.time64("us"), safe=False)
    if is_text and isinstance(sql_type, sa.Uuid):
        # Drivers spell UUIDs in upper case, the other backends in lower case.
        return pc.utf8_lower(array)  # ty: ignore[missing-attribute]
    if (
        family in UTC_SESSION
        and (pa.types.is_decimal(array.type) or pa.types.is_floating(array.type))
        and isinstance(sql_type, sa.Numeric)
        and not isinstance(sql_type, sa.Float)
        and sql_type.precision is None
    ):
        raise ValidationError(
            f"Column '{column.name}' is a numeric without a declared precision, which "
            "psqlodbc has rounded. Add 'NumericAs=12;' to the --sql-odbc-uri "
            "connection string, so that it is read in full."
        )
    return array
