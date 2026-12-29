"""PostgreSQL columns in a form that psqlodbc hands over with their values intact.

psqlodbc, PostgreSQL's ODBC driver, receives every value as text and parses it. Version
16 reads a date such as ``infinity`` as today's and one before Christ without its era,
a numeric without a declared precision with six decimals, and a ``bit(5)`` as a boolean.
It passes text through as it is, so the SQL backends that read through it select such
columns as text and parse them themselves.
"""

from __future__ import annotations

import datetime as dt
import re
import typing as t

import pyarrow as pa
import pyarrow.compute as pc
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

#: Holds any date, timestamp or amount of money PostgreSQL writes.
SHORT_TEXT = 64

#: Names the type under each domain of a table's columns, as `numeric(20,12)`.
DOMAIN_TYPES = """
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
SELECT d.name, pg_catalog.format_type(d.type, d.modifier)
FROM declared d
JOIN pg_catalog.pg_type t ON t.oid = d.type AND t.typtype <> 'd'
"""


def declared_type(sql_type: t.Any) -> t.Any:
    """The type of a column or an array element, looking through a domain."""
    while isinstance(sql_type, postgresql.DOMAIN):
        sql_type = sql_type.data_type
    return sql_type


def declared_types(
    engine: sa.Engine, table: sa.Table, columns: list[sa.ColumnElement[t.Any]]
) -> list[t.Any]:
    """The types of a table's columns, with what those under a domain declare.

    SQLAlchemy cuts the type under a domain at its first parenthesis, so that a
    ``timestamp(3) with time zone`` has no zone, a ``numeric(20,12)`` no precision, and
    a ``numeric(20,12)[]`` is no array. PostgreSQL is asked where there is a domain, and
    a domain over any other type stays one, as its reflected type has lost a length. An
    array that is reflected as one was not cut, and knows the type of its elements.
    """
    names: dict[str, str] = {}
    if any(isinstance(column.type, postgresql.DOMAIN) for column in columns):
        with engine.connect() as conn:
            found = conn.execute(
                sa.text(DOMAIN_TYPES), {"schema": table.schema, "table": table.name}
            )
            names = {name: type_name for name, type_name in found}
    return [
        _type_under(column.type, names.get(str(column.name), ""))
        if isinstance(column.type, postgresql.DOMAIN)
        else column.type
        for column in columns
    ]


def _type_under(domain: postgresql.DOMAIN, name: str) -> t.Any:
    """The type under a domain, by the name PostgreSQL gives it."""
    if isinstance(declared_type(domain), sa.ARRAY):
        return domain
    if name == "numeric" and isinstance(domain.data_type, postgresql.DOMAIN):
        # psqlodbc cuts such a number behind one domain, and reads it with all its
        # decimals behind two. No type of ours has room for as many.
        return sa.types.NULLTYPE
    return _type_from_name(name) or domain


def _type_from_name(name: str) -> t.Any:
    """Read an array, a numeric or a timestamp from its name, and nothing else."""
    if name.endswith("[]"):
        return sa.ARRAY(_type_from_name(name[:-2]) or sa.Text())
    match = re.fullmatch(
        r"(numeric|timestamp)(?:\((\d+)(?:,(-?\d+))?\))?(?: (with|without) time zone)?",
        name,
    )
    if match is None:
        return None
    kind, digits, scale, zone = match.groups()
    precision = int(digits) if digits else None
    if kind == "numeric":
        return sa.Numeric(precision, int(scale) if scale else None)
    return postgresql.TIMESTAMP(timezone=zone == "with", precision=precision)


def is_exact_number(sql_type: t.Any) -> bool:
    """Whether a type is a ``numeric``, and not a floating-point number."""
    return isinstance(sql_type, sa.Numeric) and not isinstance(sql_type, sa.Float)


def fits_decimal(texts: pa.Array, precision: int, scale: int) -> pa.Array:
    """Whether each text is a number that a decimal type holds, written in digits.

    Arrow's cast of text does not notice every number with too many digits, and can
    turn it into another one that fits the type. Zeros at the end of the decimals do not
    count: see :func:`without_extra_zeros`. The scale is not negative. One larger than
    the precision asks for zeros after the point.
    """
    whole = rf"\d{{1,{precision - scale}}}" if precision > scale else "0"
    decimals = rf"{'0' * (scale - precision)}\d{{0,{min(precision, scale)}}}0*"
    return pc.match_substring_regex(  # ty: ignore[missing-attribute]
        texts, rf"^-?{whole}(\.{decimals})?$"
    )


def without_extra_zeros(texts: pa.Array, scale: int) -> pa.Array:
    """Cut the zeros past the decimals of a type, which Arrow counts as digits."""
    return pc.replace_substring_regex(  # ty: ignore[missing-attribute]
        texts, rf"(\.\d{{{scale}}})0+$", r"\1"
    )


def as_text(column: sa.ColumnElement[t.Any]) -> sa.ColumnElement[t.Any] | None:
    """Select a date, timestamp, bit string or array as text, and nothing else.

    An array arrives as PostgreSQL writes it, where dlt expects JSON.

    The text has a length wherever there is a longest one, as a driver describes text
    without one at its size limit. SQLAlchemy reflects a domain without the length of
    its type, so a cast through one has none.
    """
    sql_type = declared_type(column.type)
    if isinstance(sql_type, (sa.Date, sa.DateTime)):
        return sa.cast(column, sa.String(SHORT_TEXT))
    if isinstance(sql_type, postgresql.BIT):
        sized = sql_type is column.type
        return sa.cast(column, sa.String(sql_type.length if sized else None))
    if isinstance(sql_type, sa.ARRAY):
        elements: sa.ColumnElement[t.Any] = column
        if is_exact_number(declared_type(sql_type.item_type)):
            # As strings, which is how dlt writes them: a JSON number may be read
            # as a floating-point one.
            elements = sa.cast(column, postgresql.ARRAY(sa.Text()))
        return sa.cast(sa.func.to_json(elements), sa.String())
    return None


def parse_date(array: pa.Array, sql_type: sa.Date | sa.DateTime) -> pa.Array:
    """Parse a date or timestamp as PostgreSQL writes it in a UTC session.

    An infinite one is the first or last that Python has, as psycopg2 reads it. One
    before Christ or after the year 9999 does not parse.
    """
    arrow_type: pa.DataType = pa.date32()
    first, last = dt.date.min.isoformat(), dt.date.max.isoformat()
    if isinstance(sql_type, sa.DateTime):
        zone = "+00" if sql_type.timezone else ""
        arrow_type = pa.timestamp("us", "UTC" if zone else None)
        first, last = (f"{end}{zone}" for end in (dt.datetime.min, dt.datetime.max))
    for text, value in (("-infinity", first), ("infinity", last)):
        array = pc.if_else(  # ty: ignore[missing-attribute]
            pc.equal(array, text),  # ty: ignore[missing-attribute]
            value,
            array,
        )
    return array.cast(arrow_type)
