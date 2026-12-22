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
   Types psqlodbc does not read faithfully are selected as text and parsed here.

Instants are UTC at every step, which each database family reaches differently:

- PostgreSQL and CrateDB: a parameter without an offset is wall time in the session's
  zone, so the session is put in UTC before the read. PostgreSQL returns an instant as
  text with its offset, CrateDB as milliseconds since the epoch.
- Microsoft SQL Server: ``datetimeoffset`` arrives as text with its offset, and a
  parameter without an offset reads as ``+00:00`` whatever the server's zone, so the
  session needs nothing.
- Any other family gets no session statement.

A zone-aware column that arrives without its zone is refused, since nothing says which
zone it is in.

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
    get_py_arrow_datatype,
)
from dlt.sources.sql_database.helpers import (
    BaseTableLoader,
    register_table_loader_backend,
)
from sqlalchemy.dialects import mssql, mysql, postgresql
from sqlalchemy.sql import visitors

from omniload.error import ValidationError
from omniload.source.sql_database.loader import DecimalColumn
from omniload.source.sql_database.odbc import (
    family_of_dialect,
    looks_like_missing_driver,
    missing_driver_error,
    odbc_uri_from_url,
)
from omniload.source.sql_database.psqlodbc import (
    SHORT_TEXT,
    as_text,
    declared_type,
    fits_decimal,
    is_exact_number,
    parse_date,
    without_extra_zeros,
)

BACKEND_NAME = "arrow_odbc"

#: Statements that put a session in UTC, for the families read through psqlodbc.
UTC_SESSION = {
    "postgresql": "SET TIME ZONE 'UTC'",
    "cratedb": "SET TIME ZONE 'UTC'",
}

#: Digits an Arrow ``decimal128`` holds. dlt's own cast takes a wider one.
MAX_DECIMAL128_PRECISION = 38

MICROSECONDS_PER_DAY = 24 * 60 * 60 * 1_000_000

#: Largest value of a text column, in units of the driver's text encoding, or of a
#: binary one, in bytes. ODBC reads into buffers sized before the first row, so a column
#: without a declared length needs a limit.
MAX_TEXT_SIZE_VARIABLE = "OMNILOAD_ARROW_ODBC_MAX_TEXT_SIZE"
MAX_BINARY_SIZE_VARIABLE = "OMNILOAD_ARROW_ODBC_MAX_BINARY_SIZE"
DEFAULT_MAX_VALUE_SIZE = 1024 * 1024

#: Read buffer. arrow-odbc's own default of 512 MiB is allocated twice, and at
#: omniload's page size a single text column is enough to fill it.
MAX_BYTES_PER_BATCH = 128 * 1024 * 1024

#: Signed types that hold every value of an unsigned one.
WIDER_SIGNED = {
    pa.uint8(): pa.int16(),
    pa.uint16(): pa.int32(),
    pa.uint32(): pa.int64(),
}

#: Types whose values sort as their text does: text itself, as far as its collation goes
#: by code point, a boolean as `0` and `1`, and a bit string by its digits.
SORTED_AS_TEXT = (sa.String, sa.Boolean, postgresql.BIT)

#: Kinds of `sa.String` with an order of their own, whatever the collation: that of the
#: declaration for an enum or a set, and one without regard to case for `citext`.
SORTED_OTHERWISE = (sa.Enum, mysql.SET, postgresql.CITEXT)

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

        if self.cursor_column is not None:
            _refuse_offset_cursor(self.cursor_column)
        options = dict(backend_kwargs or {})
        family = family_of_dialect(self.engine.dialect.name)
        text_size = _size_limit(MAX_TEXT_SIZE_VARIABLE)
        binary_size = _size_limit(MAX_BINARY_SIZE_VARIABLE)
        odbc_uri = options.pop("odbc_uri", None)
        given = bool(odbc_uri)
        sslmode = options.pop("sslmode", None)
        if not odbc_uri:
            odbc_uri = odbc_uri_from_url(
                self.engine.url, BACKEND_NAME, text_cap=text_size, sslmode=sslmode
            )
        query = t.cast("sa.Select[t.Any]", self.make_query())
        columns = list(query.selected_columns)
        selected = [_selected(column, family) for column in columns]
        query = query.with_only_columns(*selected, maintain_column_froms=True)
        if family == "mssql":
            query = _bounds_in_microseconds(query)
        sql, parameters = compile_with_parameters(query, self.engine.dialect)

        read: dict[str, t.Any] = {
            "parameters": parameters,
            "max_text_size": text_size,
            "max_binary_size": binary_size,
            # A row has to fit whatever its columns hold.
            "max_bytes_per_batch": max(
                MAX_BYTES_PER_BATCH,
                sum(
                    _widest(declared_type(column.type), family, text_size, binary_size)
                    for column in selected
                ),
            ),
            "map_schema": _without_loss,
            # Without this, a buffer that does not fit in memory aborts the process.
            "falliable_allocations": True,
        }
        if self.chunk_size:
            read["batch_size"] = int(self.chunk_size)
        if family not in ("postgresql", "cratedb"):
            # Bound as narrow text, a character outside SQL Server's code page turns
            # into another one and the comparison is silently wrong. The setting also
            # decides how result text is read and what its size limit counts, so it
            # follows the driver and never the values of a run. psqlodbc's narrow text
            # is UTF-8.
            read["payload_text_encoding"] = arrow_odbc.TextEncoding.UTF16
        read.update(options)

        try:
            conn = arrow_odbc.connect(odbc_uri)
        except Exception as exc:
            if not looks_like_missing_driver(exc):
                raise
            raise missing_driver_error(exc, family, given=given) from exc
        reader = None
        try:
            _set_up_session(conn, family)
            reader = conn.read_arrow_batches(sql, **read)
            if self.cursor_column is not None:
                # An empty table yields no batch, and dlt casts no empty column. A
                # row of nulls in the columns the driver describes takes the path of
                # a row, so the incremental key is refused as it is with rows.
                nulls = [pa.nulls(1, field.type) for field in reader.schema]
                self._as_reflected(
                    pa.RecordBatch.from_arrays(nulls, names=reader.schema.names),
                    columns,
                    family,
                )
            for batch in reader:
                if batch.num_rows:
                    yield self._as_reflected(batch, columns, family)
        except arrow_odbc.Error as exc:
            if "too large to be allocated" in str(exc):
                raise ValidationError(
                    f"There is not enough memory for the read buffer of table "
                    f"'{self.table.name}'. A column without a declared length takes "
                    f"its size limit there, {text_size} for text and {binary_size} for "
                    f"binary: lower {MAX_TEXT_SIZE_VARIABLE} or "
                    f"{MAX_BINARY_SIZE_VARIABLE}, leave columns out with "
                    f"'--sql-exclude-columns', or read a few rows at a time with "
                    f"'--page-size'. ({exc})"
                ) from exc
            if "too large to be written into the allocated buffer" not in str(exc):
                raise
            raise ValidationError(
                f"Table '{self.table.name}' holds a value larger than its read buffer. "
                f"Text values are read up to {text_size} units of the driver's text "
                f"encoding and binary ones up to {binary_size} bytes: raise {MAX_TEXT_SIZE_VARIABLE} or "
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
        caps = DestinationCapabilitiesContext.generic_capabilities()
        arrays, fields = [], []
        for column, array, field in zip(columns, batch.columns, batch.schema):
            name = str(column.name)
            try:
                array = _normalize(array, column, family)
                hint = self.columns.get(name)
                if hint and hint.get("data_type") == "time":
                    array = _time_of_day(array)
                if hint and hint.get("data_type") in ("decimal", "wei"):
                    arrow_type = get_py_arrow_datatype(hint, caps, "UTC")
                    array = _fit_decimals(array, name, arrow_type)
                field = pa.field(name, array.type, nullable=field.nullable)
                if hint and hint.get("data_type"):
                    cast = cast_arrow_as_columns_schema(
                        pa.RecordBatch.from_arrays([array], schema=pa.schema([field])),
                        {name: hint},
                        caps,
                        "UTC",
                    )
                    array, field = cast.column(0), cast.schema.field(0)
                if self.cursor_column is not None and name == self.cursor_column.name:
                    _refuse_end_of_day(array, name)
                    _refuse_binary_cursor(array, name)
                    _refuse_text_cursor(array, column, family)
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


def _fit_decimals(array: pa.Array, name: str, arrow_type: t.Any) -> pa.Array:
    """Refuse a number that a decimal type cannot hold, before it is cast to that type.

    Arrow does not notice each of them, and loads some as another number: see
    :class:`~omniload.source.sql_database.loader.ExactDecimalLoader`. A decimal of
    another type goes through its text, as the cast between the two has that flaw too.
    What is no number is left for the cast to refuse. A type with a negative scale,
    which only a column that declares one has, is not checked.
    """
    if array.type == arrow_type or arrow_type.scale < 0:
        return array
    if pa.types.is_decimal(array.type):
        array = array.cast(pa.string())
    if not (pa.types.is_string(array.type) or pa.types.is_large_string(array.type)):
        return array
    if _is_short(array, arrow_type.precision - arrow_type.scale):
        try:
            return array.cast(arrow_type)
        except pa.ArrowInvalid:
            pass  # The check below says which number it is, and how to load it.
    fits = fits_decimal(array, arrow_type.precision, arrow_type.scale)
    if pc.all(fits).as_py() is False:  # ty: ignore[missing-attribute]
        # What is left may still fit, such as `1e5` in a text column.
        column = DecimalColumn(0, name, arrow_type, text_backend=BACKEND_NAME)
        misfits = pc.invert(fits)  # ty: ignore[missing-attribute]
        fitted = [column.fit(text) for text in array.filter(misfits).to_pylist()]
        array = pc.replace_with_mask(  # ty: ignore[missing-attribute]
            array, misfits, pa.array(fitted, array.type)
        )
    return without_extra_zeros(array, arrow_type.scale)


def _is_short(texts: pa.Array, whole_digits: int) -> bool:
    """Whether Arrow's cast to a decimal with so many whole digits needs no check.

    It gets no number wrong that has at most as many characters and no exponent. An
    unsized column is read in batches of about a hundred rows, and for each of them the
    patterns of the check would take longer than the cast.
    """
    longest = pc.max(pc.binary_length(texts)).as_py() or 0  # ty: ignore[missing-attribute]
    if longest > whole_digits:
        return False
    # The bytes of all texts together, and maybe of others beside them.
    characters = texts.buffers()[2]
    written = characters.to_pybytes() if characters else b""
    return b"e" not in written and b"E" not in written


def _time_of_day(array: pa.Array) -> pa.Array:
    """Parse a PostgreSQL ``timetz`` such as ``13:45:10.5+02``, without its offset.

    dlt drops the offset as well, but parses with ``time.fromisoformat``. Python 3.10
    refuses an offset of whole hours there, and 3.14 reads 24:00 as midnight. Arrow
    refuses 24:00 on each of them, and parses a time only as part of a timestamp.
    """
    if not (pa.types.is_string(array.type) or pa.types.is_large_string(array.type)):
        return array
    array = pc.replace_substring_regex(  # ty: ignore[missing-attribute]
        array.cast(pa.string()), r"[+-]\d\d(:\d\d){0,2}$", ""
    )
    array = pc.binary_join_element_wise(  # ty: ignore[missing-attribute]
        "1970-01-01", array, " "
    )
    return array.cast(pa.timestamp("us")).cast(pa.time64("us"))


def _refuse_offset_cursor(column: sa.Column[t.Any]) -> None:
    """Refuse a PostgreSQL ``timetz`` as the cursor column.

    dlt keeps the cursor without its offset. The next run would compare it as a time in
    UTC, while PostgreSQL orders the column by the instant, and skip rows between them.
    """
    sql_type = declared_type(column.type)
    if isinstance(sql_type, sa.Time) and sql_type.timezone:
        raise ValidationError(
            f"Column '{column.name}' is a time with an offset, which is lost in the "
            "position of an incremental load, so later runs would skip rows. Use "
            "another incremental key."
        )


def _refuse_end_of_day(array: pa.Array, name: str) -> None:
    """Refuse a time of 24:00 in the cursor column, as PostgreSQL may hold one.

    dlt keeps the cursor as a Python time, which has no 24:00 and becomes midnight.
    The next run would then start from midnight and load every row again.
    """
    if not pa.types.is_time(array.type):
        return
    microseconds = array.cast(pa.time64("us")).cast(pa.int64())
    bounds = pc.min_max(microseconds).as_py()  # ty: ignore[missing-attribute]
    if bounds["max"] is not None and bounds["max"] >= MICROSECONDS_PER_DAY:
        raise ValidationError(
            f"Column '{name}' holds a time of 24:00:00, which cannot be kept as the "
            "position of an incremental load. Use another incremental key."
        )


def _refuse_binary_cursor(array: pa.Array, name: str) -> None:
    """Refuse a binary cursor column, such as a SQL Server ``rowversion``.

    arrow-odbc binds every parameter as text, so the next run could not compare the
    column with the bytes dlt stores.
    """
    arrow_type = array.type
    if (
        pa.types.is_binary(arrow_type)
        or pa.types.is_large_binary(arrow_type)
        or pa.types.is_fixed_size_binary(arrow_type)
    ):
        raise ValidationError(
            f"Column '{name}' is binary, which the 'arrow_odbc' SQL backend cannot "
            "resume an incremental load from. Use another incremental key, or "
            "'--sql-backend pyarrow'."
        )


def _refuse_text_cursor(
    array: pa.Array, column: sa.ColumnElement[t.Any], family: str | None
) -> None:
    """Refuse a cursor column that loads as text and sorts another way.

    dlt finds the latest value among the texts, where ``9`` comes after ``100``, and
    drops what the database returns past it. A numeric over a domain is such a column,
    as is one without a declared precision under ``--sql-reflection-level minimal``.

    The collation of a text column is not checked. Most are not by code point, and many
    keys, such as ISO 8601 dates, sort alike in either.
    """
    if not (pa.types.is_string(array.type) or pa.types.is_large_string(array.type)):
        return
    sql_type = declared_type(column.type)
    if isinstance(sql_type, sa.Uuid):
        # SQL Server and MariaDB compare the last group of digits first, and CrateDB
        # sorts one that starts with `8` to `f` before the others.
        sorts_alike = family == "postgresql"
    else:
        sorts_alike = isinstance(sql_type, SORTED_AS_TEXT) and not isinstance(
            sql_type, SORTED_OTHERWISE
        )
    if not sorts_alike:
        raise ValidationError(
            f"Column '{column.name}' loads as text, which does not sort as its type "
            f"{column.type!r} does, so an incremental load would skip rows. Use another "
            "incremental key."
        )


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


def _bounds_in_microseconds(query: sa.Select[t.Any]) -> sa.Select[t.Any]:
    """Compare a SQL Server ``datetime`` or ``smalldatetime`` with a ``datetime2``.

    SQL Server converts text to the type of the column it is compared with, and
    refuses text finer than that type, such as a bound in microseconds. The other
    backends pass a ``datetime2``, which the column is converted to instead.
    """

    def replace(element: t.Any, **_: t.Any) -> t.Any:
        if (
            isinstance(element, sa.BindParameter)
            # The values of an `IN` list are expanded into parameters of their own.
            and not element.expanding
            and type(element.type) in (sa.DateTime, sa.DATETIME, mssql.SMALLDATETIME)
        ):
            return sa.cast(element, mssql.DATETIME2())
        return None

    return t.cast("sa.Select[t.Any]", visitors.replacement_traverse(query, {}, replace))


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
        return value.isoformat(timespec=_timespec(value))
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


#: Types whose values take a few bytes each, whatever the value limits.
NARROW_TYPES = (
    sa.Integer,
    sa.Numeric,
    sa.Float,
    sa.Boolean,
    sa.Date,
    sa.DateTime,
    sa.Time,
    sa.Uuid,
)


def _widest(
    sql_type: t.Any, family: str | None, text_size: int, binary_size: int
) -> int:
    """An upper bound of the bytes a value of a column takes in the read buffer.

    A driver describes text or binary without a declared length, or a type it does
    not know, at the size limit, and text at two bytes per unit where it hands over
    UTF-16. Every other column takes a few bytes. CrateDB never tells the driver a
    length, whatever the column declares.
    """
    overhead = 1024
    if isinstance(sql_type, NARROW_TYPES):
        return overhead
    length = None if family == "cratedb" else getattr(sql_type, "length", None)
    if isinstance(sql_type, (sa.String, sa.LargeBinary, sa.BINARY, sa.VARBINARY)) and (
        length is not None
    ):
        return 4 * (length + 1) + overhead
    return 2 * max(text_size, binary_size) + overhead


def _size_limit(variable: str) -> int:
    text = os.environ.get(variable)
    if not text:
        return DEFAULT_MAX_VALUE_SIZE
    if not (text.isascii() and text.isdigit() and int(text)):
        raise ValidationError(f"{variable} must be a positive whole number: {text}")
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
    - An unsigned integer of up to 32 bits, such as SQL Server's ``tinyint``, takes
      the next wider signed type, which every destination has. No tested driver
      yields a 64-bit one, which has none. Without a type from dlt, as under
      ``--sql-reflection-level minimal``, a destination may read it as signed.
    """

    def corrected(arrow_type: pa.DataType) -> pa.DataType:
        if pa.types.is_float32(arrow_type):
            return pa.float64()
        if arrow_type in WIDER_SIGNED:
            return WIDER_SIGNED[arrow_type]
        if pa.types.is_timestamp(arrow_type) and arrow_type.unit == "ns":
            return pa.timestamp("us", arrow_type.tz)
        return arrow_type

    return pa.schema([field.with_type(corrected(field.type)) for field in schema])


def _is_cratedb_array(sql_type: t.Any) -> bool:
    """Whether a type is an array, including the dialect's own for objects and vectors."""
    from sqlalchemy_cratedb.type import FloatVector, ObjectArray

    return isinstance(sql_type, (sa.ARRAY, type(ObjectArray), FloatVector))


def _selected(
    column: sa.ColumnElement[t.Any], family: str | None
) -> sa.ColumnElement[t.Any]:
    """Select a column in a form that reaches Arrow with its value intact.

    What psqlodbc does to a value is described in
    :mod:`omniload.source.sql_database.psqlodbc`. It also reads a numeric ``NaN`` as
    zero for this reader. arrow-odbc reads an OID or an ``xid`` as signed, and a bit
    string makes it abort the process. CrateDB has no form of an array that is JSON, so
    it is refused there.

    Text has a length wherever there is a longest one: the driver describes text without
    one at the size limit, and the read buffer is sized by that. SQLAlchemy reflects a
    domain without the precision of its type, so a cast through one has no length.

    The alias is an anonymous one. Under the name of the column, an `ORDER BY` on that
    name would sort the text, and a limited read would return the wrong rows.
    """
    sql_type = declared_type(column.type)
    sized = sql_type is column.type
    selected: sa.ColumnElement[t.Any]
    if is_exact_number(sql_type) and family in UTC_SESSION:
        # No column CrateDB stores needs this today; it is kept for CrateDB as a
        # defence, since both families are read through psqlodbc.
        length = None
        if sized and sql_type.precision is not None:
            # A sign, a decimal point and a leading zero, or `NaN`.
            length = sql_type.precision + abs(sql_type.scale or 0) + 3
        selected = sa.cast(column, sa.String(length))
    elif family == "cratedb" and isinstance(sql_type, sa.DateTime):
        selected = sa.cast(column, sa.BigInteger())
    elif family == "cratedb" and _is_cratedb_array(sql_type):
        raise ValidationError(
            f"Column '{column.name}' is an array, which the 'arrow_odbc' SQL backend "
            "does not read from CrateDB. Exclude it with '--sql-exclude-columns', or "
            "read the table with '--sql-backend pyarrow'."
        )
    elif family != "postgresql":
        return column
    elif (text := as_text(column)) is not None:
        selected = text
    elif isinstance(sql_type, postgresql.MONEY):
        selected = sa.cast(column, sa.String(SHORT_TEXT))
    elif isinstance(sql_type, postgresql.OID):
        selected = sa.cast(column, sa.BigInteger())
    elif isinstance(sql_type, sa.types.NullType):
        # A type SQLAlchemy does not know, which the other backends read as text. The
        # driver reads an `xid` as a signed number.
        selected = sa.cast(column, sa.String())
    else:
        return column
    return selected.label(None)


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
    sql_type = declared_type(column.type)
    is_text = pa.types.is_string(array.type) or pa.types.is_large_string(array.type)
    if (
        is_text
        and family == "postgresql"
        and isinstance(sql_type, (sa.Date, sa.DateTime))
    ):
        return parse_date(array, sql_type)
    if family == "cratedb" and isinstance(sql_type, sa.DateTime):
        return _from_epoch(array, sql_type)
    if is_text and family == "postgresql" and isinstance(sql_type, sa.JSON):
        # The other backends read the JSON literal `null` as no value.
        is_null = pc.equal(  # ty: ignore[missing-attribute]
            pc.utf8_trim_whitespace(array),  # ty: ignore[missing-attribute]
            "null",
        )
        return pc.if_else(  # ty: ignore[missing-attribute]
            is_null, pa.scalar(None, array.type), array
        )
    if _is_zone_aware(sql_type):
        if is_text:
            # '2022-01-01 12:00:00.1234567 +02:00', as SQL Server's driver has it.
            for pattern in (r"(\.\d{6})\d+", r" ([+-]\d\d:\d\d)$"):
                array = pc.replace_substring_regex(  # ty: ignore[missing-attribute]
                    array, pattern, r"\1"
                )
            return array.cast(pa.timestamp("us", "UTC"))
        if pa.types.is_timestamp(array.type) and array.type.tz is None:
            raise ValidationError(
                f"Column '{column.name}' is time-zone-aware, and its ODBC driver "
                "returned it without a zone, so its instants are unknown. Read the "
                "table with '--sql-backend pyarrow'."
            )
    if pa.types.is_time64(array.type) and array.type.unit == "ns":
        return array.cast(pa.time64("us"), safe=False)
    if is_text and isinstance(sql_type, sa.Uuid):
        # Drivers spell UUIDs in upper case, the other backends in lower case.
        return pc.utf8_lower(array)  # ty: ignore[missing-attribute]
    if is_text and is_exact_number(sql_type) and sql_type.precision is not None:
        # Arrow cannot write a decimal with more decimals than this as text again.
        scale = sql_type.scale or 0
        if max(sql_type.precision, scale) <= MAX_DECIMAL128_PRECISION:
            return array.cast(pa.decimal128(sql_type.precision, scale))
    return array


def _from_epoch(array: pa.Array, sql_type: t.Any) -> pa.Array:
    """Read milliseconds since the epoch, within the years 1 to 9999.

    psqlodbc reads a later one as today's date. No other backend reads one at all.
    """
    bounds = pc.min_max(array).as_py()  # ty: ignore[missing-attribute]
    if bounds["min"] is not None:
        epoch = dt.datetime(1970, 1, 1)
        for value in bounds.values():
            try:
                epoch + dt.timedelta(milliseconds=value)
            except OverflowError as exc:
                raise pa.ArrowInvalid(
                    f"{value} ms is not in the years 1 to 9999"
                ) from exc
    zone = "UTC" if _is_zone_aware(sql_type) else None
    return array.cast(pa.timestamp("ms", zone)).cast(pa.timestamp("us", zone))
