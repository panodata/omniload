"""Column types for the SQLite and Turso destinations.

Imported only when dlt builds the destination, so loading the registry stays cheap.
"""

from typing import Any

from dlt.destinations.impl.sqlalchemy.type_mapper import SqlalchemyTypeMapper

from omniload.source.sql_database.sqlite import ExactNumeric


class SqliteTypeMapper(SqlalchemyTypeMapper):
    """Store an integer in a decimal column with all its digits.

    SQLAlchemy binds each decimal as a floating-point number, which rounds integers
    beyond 2 ** 53. The declared type of the column stays the same.
    """

    def db_type_from_decimal_type(self, column, table):
        numeric: Any = super().db_type_from_decimal_type(column, table)
        return ExactNumeric(numeric.precision, numeric.scale)

    def db_type_from_wei_type(self, column, table):
        numeric: Any = super().db_type_from_wei_type(column, table)
        return ExactNumeric(numeric.precision, numeric.scale)
