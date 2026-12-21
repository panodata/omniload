"""SQL source backend that reads through adbcBridge (ADBC over ODBC).

Registered with dlt as the ``adbcbridge`` table-loader backend, next to
``sqlalchemy``, ``pyarrow`` and ``connectorx``. SQLAlchemy still reflects the
table and compiles the query, incremental cursor and all; adbcBridge then runs
the compiled SQL through the database's ODBC driver and yields Arrow record
batches, so ``append`` and ``merge`` loads keep their usual state handling.

The ODBC connection string is derived from the source URI for the database
families whose ODBC drivers omniload's container image carries (PostgreSQL,
Microsoft SQL Server), plus CrateDB over its PostgreSQL wire protocol and
MySQL. Any other database, or a non-standard driver registration, is reached
by giving the ODBC connection string explicitly with ``--sql-odbc-uri``.

PostgreSQL's driver changes some values, so those columns are selected as text and
parsed here: see :mod:`omniload.source.sql_database.psqlodbc`. Every other column has
the type adbcBridge gives it.
"""

from __future__ import annotations

import typing as t
from collections.abc import Iterator

import pyarrow as pa
import sqlalchemy as sa
from dlt.common.arithmetics import DEFAULT_NUMERIC_PRECISION, DEFAULT_NUMERIC_SCALE
from dlt.sources.sql_database.helpers import (
    BaseTableLoader,
    register_table_loader_backend,
)
from sqlalchemy.dialects import postgresql

from omniload.error import ValidationError
from omniload.source.sql_database.odbc import (
    family_of_dialect,
    looks_like_missing_driver,
    missing_driver_error,
    odbc_uri_from_url,
)
from omniload.source.sql_database.psqlodbc import (
    as_text,
    declared_type,
    is_exact_number,
    parse_date,
)

BACKEND_NAME = "adbcbridge"

#: Names the columns of a table that are a ``numeric`` with a declared precision,
#: looking through domains.
SIZED_NUMBERS = """
WITH RECURSIVE declared (name, type, modifier) AS (
    SELECT a.attname, a.atttypid, a.atttypmod
    FROM pg_catalog.pg_attribute a
    JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = :schema AND c.relname = :table AND a.attnum > 0
    UNION ALL
    SELECT d.name, t.typbasetype, t.typtypmod
    FROM declared d
    JOIN pg_catalog.pg_type t ON t.oid = d.type AND t.typtype = 'd'
)
SELECT name FROM declared
WHERE type = 'pg_catalog.numeric'::regtype AND modifier <> -1
"""

_registered = False


def register() -> None:
    """Register the ``adbcbridge`` backend with dlt (idempotent).

    Imports adbcbridge lazily, so the optional dependency is only required when
    the backend is actually selected.
    """
    global _registered
    try:
        import adbcbridge  # noqa: F401
    except ImportError as exc:  # pragma: no cover - exercised without the extra
        raise ValidationError(
            "The 'adbcbridge' SQL backend needs the adbcbridge package and an ODBC "
            "driver manager: pip install 'omniload[adbcbridge]'"
        ) from exc
    if not _registered:
        register_table_loader_backend(BACKEND_NAME, AdbcBridgeTableLoader)
        _registered = True


class AdbcBridgeTableLoader(BaseTableLoader):
    """dlt table loader that executes the compiled query through adbcBridge."""

    def load_rows(
        self, backend_kwargs: dict[str, t.Any] | None = None
    ) -> Iterator[t.Any]:
        import adbcbridge

        kwargs = dict(backend_kwargs or {})
        sslmode = kwargs.pop("sslmode", None)
        given = kwargs.pop("odbc_uri", None)
        odbc_uri = given or odbc_uri_from_url(self.engine.url, sslmode=sslmode)
        family = family_of_dialect(self.engine.dialect.name)
        query = self.make_query()
        columns: list[sa.ColumnElement[t.Any]] = []
        unsized: set[str] = set()
        if family == "postgresql":
            select = t.cast("sa.Select[t.Any]", query)
            columns = list(select.selected_columns)
            unsized = self._unsized_numbers(columns)
            query = select.with_only_columns(
                *(_selected(column, unsized) for column in columns),
                maintain_column_froms=True,
            )
        sql = self.compile_query(query)
        options: dict[str, t.Any] = {}
        if self.chunk_size:
            options["batch_size"] = int(self.chunk_size)
        options.update(kwargs)
        try:
            conn = adbcbridge.connect(uri=odbc_uri, autocommit=True, **options)
        except Exception as exc:
            if not looks_like_missing_driver(exc):
                raise
            raise missing_driver_error(exc, family, given=bool(given)) from exc
        with conn, conn.cursor() as cur:
            cur.execute(sql)
            if columns:
                yield from self._postgresql_batches(
                    cur.fetch_record_batch(), columns, unsized
                )
            else:
                yield from cur.fetch_record_batch()

    def _unsized_numbers(self, columns: list[sa.ColumnElement[t.Any]]) -> set[str]:
        """Name the columns that are a ``numeric`` without a declared precision.

        SQLAlchemy reflects a domain without the precision of its type, so PostgreSQL
        is asked where one is involved.
        """
        numbers = {
            str(column.name): column.type
            for column in columns
            if is_exact_number(declared := declared_type(column.type))
            and declared.precision is None
        }
        if any(isinstance(kind, postgresql.DOMAIN) for kind in numbers.values()):
            names = {"schema": self.table.schema, "table": self.table.name}
            with self.engine.connect() as conn:
                return set(numbers).difference(
                    conn.scalars(sa.text(SIZED_NUMBERS), names)
                )
        return set(numbers)

    def _postgresql_batches(
        self,
        reader: pa.RecordBatchReader,
        columns: list[sa.ColumnElement[t.Any]],
        unsized: set[str],
    ) -> Iterator[pa.RecordBatch]:
        """Yield batches under the reflected column names, with their texts parsed.

        A value without a counterpart in the column's Arrow type fails the read, here
        or in adbcBridge, whose message names the column.
        """
        try:
            for batch in reader:
                arrays, fields = [], []
                for column, array, field in zip(columns, batch.columns, batch.schema):
                    try:
                        array = _parsed(array, column, unsized)
                    except pa.ArrowInvalid as exc:
                        raise ValidationError(
                            self._unreadable(f"column '{column.name}': {exc}")
                        ) from exc
                    arrays.append(array)
                    fields.append(
                        field.with_name(str(column.name)).with_type(array.type)
                    )
                yield pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields))
        except OSError as exc:
            if "Could not parse" not in str(exc):
                raise
            raise ValidationError(self._unreadable(str(exc))) from exc

    def _unreadable(self, problem: str) -> str:
        """Say what the backend cannot read, and what reads it whatever its type."""
        query = f"SELECT ..., <column>::text AS <column> FROM {self.table.fullname}"  # noqa: S608
        return (
            f"The '{BACKEND_NAME}' SQL backend cannot read a value of table "
            f"'{self.table.name}': {problem}. Select that column as text in a query, "
            f"which the 'sqlalchemy' backend reads: --source-table 'query:{query}'."
        )


def _selected(
    column: sa.ColumnElement[t.Any], unsized: set[str]
) -> sa.ColumnElement[t.Any]:
    """Select a column in a form that reaches Arrow with its value intact.

    The alias is an anonymous one. Under the name of the column, an `ORDER BY` on that
    name would sort the text, and a limited read would return the wrong rows.
    """
    text = as_text(column)
    if text is None and column.name in unsized:
        text = sa.cast(column, sa.String())
    return column if text is None else text.label(None)


def _parsed(
    array: pa.Array, column: sa.ColumnElement[t.Any], unsized: set[str]
) -> pa.Array:
    """Give a PostgreSQL column that was selected as text its own type.

    A timestamp has the unit adbcBridge gives its declared precision. A numeric without
    a declared precision has the one dlt gives it.
    """
    sql_type = declared_type(column.type)
    if isinstance(sql_type, sa.Date):
        return parse_date(array, sql_type)
    if isinstance(sql_type, sa.DateTime):
        precision = getattr(sql_type, "precision", None)
        unit = (
            "us" if precision is None or precision > 3 else "ms" if precision else "s"
        )
        array = parse_date(array, sql_type)
        # Only an infinite one has more digits than the column declares.
        return array.cast(pa.timestamp(unit, array.type.tz), safe=False)
    if column.name in unsized:
        return array.cast(
            pa.decimal128(DEFAULT_NUMERIC_PRECISION, DEFAULT_NUMERIC_SCALE)
        )
    if pa.types.is_uint32(array.type):
        # An OID or an `xid`, which a destination may take as signed.
        return array.cast(pa.int64())
    return array
