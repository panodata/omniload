import re
from typing import Any, Sequence, Union

import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.dialects import registry

# omniload standardizes on `cratedb://`, while the relaxed PostgreSQL dialect
# (built for CrateDB's PostgreSQL wire protocol) is registered as PostgreSQL.
registry.register("cratedb", "sqlalchemy_postgresql_relaxed.psycopg", "dialect")

_BIGQUERY_SCHEMA_DDL = re.compile(r"^\s*(DROP|CREATE)\s+SCHEMA\b", re.IGNORECASE)
_BIGQUERY_TABLE_DDL = re.compile(r"^\s*(CREATE|ALTER)\s+TABLE\b", re.IGNORECASE)
_BIGQUERY_TYPE_ALIASES = (
    (re.compile(r"\bVARCHAR\s*\(\s*\d+\s*\)", re.IGNORECASE), "STRING"),
    (re.compile(r"\bVARCHAR\b", re.IGNORECASE), "STRING"),
    (re.compile(r"\bINTEGER\b", re.IGNORECASE), "INT64"),
    (re.compile(r"\bDATETIME\b", re.IGNORECASE), "TIMESTAMP"),
)


def _adapt_bigquery_emulator_engine(engine: sa.Engine, project: str) -> None:
    """Translate generic test SQL into what the BigQuery emulator accepts."""
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import bigquery

    from omniload.util.bigquery import emulator_endpoint

    client = bigquery.Client(
        project,
        credentials=AnonymousCredentials(),
        location="US",
        client_options={"api_endpoint": emulator_endpoint()},
    )

    @event.listens_for(engine, "before_cursor_execute", retval=True)
    def translate(conn, cursor, statement, parameters, context, executemany):
        schema_ddl = _BIGQUERY_SCHEMA_DDL.match(statement)
        if schema_ddl:
            action = schema_ddl.group(1).upper()
            schema = statement.split()[-1].strip("`")
            dataset = f"{project}.{schema}"
            if action == "DROP":
                client.delete_dataset(dataset, delete_contents=True, not_found_ok=True)
            else:
                client.create_dataset(bigquery.Dataset(dataset), exists_ok=True)
            return "SELECT 1", parameters
        if _BIGQUERY_TABLE_DDL.match(statement):
            for pattern, replacement in _BIGQUERY_TYPE_ALIASES:
                statement = pattern.sub(replacement, statement)
        return statement, parameters


def dbengine(uri: str, **kwargs: Any) -> sa.Engine:
    """Create a SQLAlchemy engine, disabling transaction control for CrateDB."""
    # CrateDB does not support transaction control and rejects ROLLBACK.
    if str(uri).startswith("cratedb://"):
        kwargs.setdefault("isolation_level", "AUTOCOMMIT")
    from omniload.util.bigquery import emulator_enabled, ensure_emulator_compatibility

    is_bigquery_emulator = str(uri).startswith("bigquery://") and emulator_enabled()
    if is_bigquery_emulator:
        # create_engine calls sqlalchemy-bigquery's client builder immediately.
        ensure_emulator_compatibility()
    engine = sa.create_engine(uri, **kwargs)
    if is_bigquery_emulator:
        _adapt_bigquery_emulator_engine(
            engine, sa.engine.make_url(str(uri)).host or "test"
        )
    return engine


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
