"""Exact integers for the SQL source, from SQLite and what reads its files."""

import math
from decimal import Decimal
from typing import Any

import sqlalchemy as sa

#: The integers that SQLite stores. It keeps any larger number as a floating-point one.
SMALLEST_INTEGER, LARGEST_INTEGER = -(2**63), 2**63 - 1


class ExactNumeric(sa.Numeric):
    """A `DECIMAL` or `NUMERIC` of SQLite that keeps the digits of an integer.

    SQLite stores a whole number in such a column as an integer of up to 64 bits, and
    the driver returns it as one. SQLAlchemy expects a floating-point number, which holds
    integers up to 2 ** 53 only, and converts each value through one, in both directions.
    """

    def result_processor(self, dialect, coltype):
        """Convert an integer by its digits, and any other value as SQLAlchemy does."""
        convert: Any = super().result_processor(dialect, coltype)
        if convert is None:
            return None
        # What SQLAlchemy writes after a whole number, such as `.00` for a scale of 2.
        decimals = format(convert(0), "f")[1:]

        def process(value):
            # Not a boolean, which is an `int` for `isinstance`.
            if type(value) is int:
                return Decimal(f"{value}{decimals}")
            return convert(value)

        return process

    def bind_processor(self, dialect):
        """Bind an integer as one if a floating-point number does not hold it."""
        convert: Any = super().bind_processor(dialect)

        def process(value):
            number = convert(value)
            if (
                isinstance(value, (int, Decimal))
                and number != value
                and math.isfinite(number)
                and SMALLEST_INTEGER <= value <= LARGEST_INTEGER
                and int(value) == value
            ):
                return int(value)
            return number

        return process
