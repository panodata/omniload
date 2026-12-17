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
"""

from __future__ import annotations

import typing as t
from collections.abc import Iterator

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

BACKEND_NAME = "adbcbridge"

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
        query = self.compile_query(self.make_query())
        options: dict[str, t.Any] = {}
        if self.chunk_size:
            options["batch_size"] = int(self.chunk_size)
        options.update(kwargs)
        try:
            conn = adbcbridge.connect(uri=odbc_uri, autocommit=True, **options)
        except Exception as exc:
            if not looks_like_missing_driver(exc):
                raise
            family = family_of_dialect(self.engine.url.get_backend_name())
            raise missing_driver_error(exc, family, given=bool(given)) from exc
        with conn:
            with conn.cursor() as cur:
                cur.execute(query)
                yield from cur.fetch_record_batch()
