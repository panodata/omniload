from typing import Any, Sequence, Union

import sqlalchemy as sa
from sqlalchemy.dialects import registry

# omniload standardizes on `cratedb://`, while the relaxed PostgreSQL dialect
# (built for CrateDB's PostgreSQL wire protocol) is registered as PostgreSQL.
registry.register("cratedb", "sqlalchemy_postgresql_relaxed.psycopg", "dialect")


def dbengine(uri: str, **kwargs: Any) -> sa.Engine:
    """Create a SQLAlchemy engine, disabling transaction control for CrateDB."""
    # CrateDB does not support transaction control and rejects ROLLBACK.
    if str(uri).startswith("cratedb://"):
        kwargs.setdefault("disable_transaction_control", True)
    return sa.create_engine(uri, **kwargs)


def dbquery(
    uri: str, query: str, fetch: bool = False, mappings: bool = False
) -> Union[Sequence[Union[sa.Row[Any], sa.RowMapping]], None]:
    """Query database using SQLAlchemy and optionally return results."""

    engine = dbengine(uri, poolclass=sa.NullPool)
    response = None
    with engine.connect() as conn:
        res = conn.exec_driver_sql(query)
        if fetch:
            if mappings:
                response = res.mappings().fetchall()
            else:
                response = res.fetchall()
    engine.dispose()
    return response


def get_query_result(uri: str, query: str, fetch: bool = True, mappings: bool = False):
    """Query database using SQLAlchemy and return results."""
    return dbquery(uri, query, fetch=True, mappings=mappings)
