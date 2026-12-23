import base64
import contextlib
import json
import sys
from datetime import date, datetime, time, timezone
from decimal import Decimal
from typing import (
    Any,
    Callable,
    Dict,
    Iterator,
    List,
    Literal,
    Optional,
    Type,
    TypeAlias,
    Union,
    cast,
)
from urllib.parse import parse_qs, urlencode, urlparse

import pendulum
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.extract import Incremental
from dlt.extract import Incremental as dlt_incremental
from dlt.sources.sql_database import BaseTableLoader

from omniload.core.registry import SOURCE_CAPABILITIES
from omniload.core.tablename import Defaults, TableName
from omniload.error import ValidationError
from omniload.util.network import host_for_url

EXASOL_SESSION_SETUP = "ALTER SESSION SET TIME_ZONE = 'UTC'"
# The backends Exasol is read with, the two the integration tests run. They read
# through the SQLAlchemy engine, and so through the listener that puts each session in
# UTC; adbcbridge, arrow_odbc and connectorx open a connection of their own, outside it.
EXASOL_ENGINE_BACKENDS = ("sqlalchemy", "pyarrow")


def _exasol_utc_session(dbapi_connection, connection_record) -> None:
    """Put a new Exasol connection in a UTC session, or fail the connection.

    Exasol returns TIMESTAMP WITH LOCAL TIME ZONE values as naive wall time in the
    session time zone, and dlt reads naive timestamps as UTC, so any other session
    zone shifts every such instant by its offset. Reading on in the server's zone
    would load those wrong instants without an error, so a failure here is raised.
    """
    try:
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(EXASOL_SESSION_SETUP)
        finally:
            cursor.close()
    except Exception as exc:
        # SQLAlchemy closes a connection stranded by a failed connect event only
        # from 2.0.53 on.
        with contextlib.suppress(Exception):
            dbapi_connection.close()
        raise RuntimeError(
            f"Exasol: {EXASOL_SESSION_SETUP!r} failed on a new connection, so "
            f"TIMESTAMP WITH LOCAL TIME ZONE values cannot be read correctly: {exc}"
        ) from exc


def _disable_exasol_telemetry() -> None:
    """Turn off pyexasol's usage telemetry, as omniload does for dlt's.

    pyexasol 3 reports each new connection to Exasol's metrics endpoint through
    exasol-telemetry-client. Earlier pyexasol releases have neither, so there is
    nothing to turn off.
    """
    try:
        from exasol.telemetry import client as telemetry
    except ImportError:
        return
    telemetry.disable()


def _exasol_engine_adapter(engine):
    """Prepare an Exasol engine before it opens its first connection.

    Turns off pyexasol's telemetry and attaches the UTC session listener.
    SQLAlchemy registers a given function once per target, so applying this twice
    to one engine still runs the statement once per new connection.
    """
    from sqlalchemy import event

    _disable_exasol_telemetry()
    event.listen(engine, "connect", _exasol_utc_session)
    return engine


def _duckdb_engine_adapter(engine):
    """Have SQLAlchemy take the decimals of DuckDB as they are.

    DuckDB returns and binds a `Decimal` with all its digits. duckdb-engine does not say
    so, and SQLAlchemy then converts each one through a floating-point number. The flag
    has to be set before the first statement, as SQLAlchemy keeps the converters.
    https://github.com/Mause/duckdb_engine/issues/1411
    """
    engine.dialect.supports_native_decimal = True
    return engine


def _sqlite_engine_adapter(engine):
    """Have SQLAlchemy keep the digits of an integer in a decimal column of SQLite.

    The types have to be set before the first statement, as SQLAlchemy keeps the
    converters. `Float` is a `Numeric` for SQLAlchemy, and stays as it is.
    """
    from sqlalchemy import Float, Numeric

    from omniload.source.sql_database.sqlite import ExactNumeric

    engine.dialect.colspecs = {
        **engine.dialect.colspecs,
        Numeric: ExactNumeric,
        Float: Float,
    }
    return engine


def _naive_utc(value):
    """Convert an aware datetime to naive UTC; return anything else unchanged."""
    if isinstance(value, datetime) and value.utcoffset() is not None:
        utc = value.astimezone(timezone.utc)
        return datetime(
            utc.year,
            utc.month,
            utc.day,
            utc.hour,
            utc.minute,
            utc.second,
            utc.microsecond,
        )
    return value


class SqlSourceRouter:
    """Adapt SQLAlchemy-compatible source URIs into dlt SQL table resources."""

    table_builder: Callable

    def __init__(self, table_builder=None) -> None:
        """Use dlt's SQL table builder unless a test double is supplied."""
        if table_builder is None:
            from dlt.sources.sql_database import sql_table

            table_builder = sql_table

        self.table_builder = table_builder

    def handles_incrementality(self) -> bool:
        """Return whether this source owns incremental cursor handling."""
        return False

    def dlt_source(self, uri: str, table: str, **kwargs):
        """Build a dlt SQL resource after normalizing supported SQL URI variants."""
        table_fields = TableName(catalog=None, schema="custom", table="custom")
        scheme = urlparse(uri).scheme
        if not scheme and uri.startswith("oracle+cx_oracle://"):
            # RFC 3986 schemes don't allow underscores, so `urlparse` rejects
            # SQLAlchemy's `oracle+cx_oracle` driver name.
            scheme = "oracle+cx_oracle"
        # `sqlite+<driver>` (e.g. pyturso's `sqlite+turso`) is still a SQLite file,
        # whose only schema without an ATTACH is `main`.
        is_sqlite = scheme.split("+", 1)[0] == "sqlite"
        is_exasol = scheme.split("+", 1)[0] == "exa"
        if not table:
            # Empty table options remain temporarily valid for pipeline elements that
            # do not name a table. SQL reflection will report the missing table as it
            # did before table capabilities were introduced.
            table_fields = TableName(
                catalog=None,
                schema="main" if is_sqlite else None,
                table="",
            )
        elif not table.startswith("query:"):
            table_fields = SOURCE_CAPABILITIES[scheme].parse(
                table, Defaults(schema="main") if is_sqlite else None
            )
            if is_sqlite:
                table_fields = TableName(
                    catalog=None,
                    schema="main",
                    table=table_fields.table,
                )

        if is_exasol:
            # The Exasol dialect binds a datetime by formatting it, dropping any UTC
            # offset unconverted. Sessions run in UTC (see _exasol_utc_session), so
            # aware bounds become naive UTC, for the incremental and `query:` alike.
            for bound in ("interval_start", "interval_end"):
                if bound in kwargs:
                    kwargs[bound] = _naive_utc(kwargs[bound])

        incremental = None
        if kwargs.get("incremental_key"):
            start_value = kwargs.get("interval_start")
            end_value = kwargs.get("interval_end")
            incremental = dlt_incremental(
                kwargs.get("incremental_key", ""),
                initial_value=start_value,
                end_value=end_value,
                range_end="closed",
                range_start="closed",
            )

        engine_adapter_callback = None
        if is_exasol:
            engine_adapter_callback = _exasol_engine_adapter
        if is_sqlite:
            engine_adapter_callback = _sqlite_engine_adapter

        if uri.startswith("md://") or uri.startswith("motherduck://"):
            parsed_uri = urlparse(uri)
            query_params = parse_qs(parsed_uri.query)
            # Convert md:// URI to duckdb:///md: format
            db_path = parsed_uri.path or parsed_uri.netloc
            db_path = db_path.lstrip("/")

            token = query_params.get("token", [""])[0]
            if not token:
                raise ValueError("Token is required for MotherDuck connection")
            uri = f"duckdb:///md:{db_path}?motherduck_token={token}"

        if uri.startswith("duckdb:"):
            engine_adapter_callback = _duckdb_engine_adapter

        if uri.startswith("postgres://"):
            # SQLAlchemy 1.4 dropped the `postgres` dialect name. Rewrite only the
            # scheme, as a query value may hold the same text.
            uri = uri.replace("postgres://", "postgresql://", 1)

        if uri.startswith("mysql://"):
            uri = uri.replace("mysql://", "mysql+pymysql://")

        # Handle Databricks OAuth M2M authentication
        if uri.startswith("databricks://"):
            parsed_uri = urlparse(uri)
            query_params = parse_qs(parsed_uri.query)
            client_id = query_params.get("client_id", [None])[0]
            client_secret = query_params.get("client_secret", [None])[0]

            if client_id and client_secret:
                from omniload.util.auth import get_databricks_oauth_token

                server_hostname = parsed_uri.hostname
                if not server_hostname:
                    raise ValueError("Databricks URI must include a server hostname")

                # Exchange client credentials for access token
                access_token = get_databricks_oauth_token(
                    server_hostname, client_id, client_secret
                )

                # Remove client_id and client_secret from query params
                filtered_params = {
                    k: v
                    for k, v in query_params.items()
                    if k not in ("client_id", "client_secret")
                }

                # Rebuild URI preserving all components (port, path, etc.)
                uri = parsed_uri._replace(
                    netloc=f"token:{access_token}@{parsed_uri.netloc.split('@')[-1]}",
                    query=urlencode(filtered_params, doseq=True)
                    if filtered_params
                    else "",
                ).geturl()

        # Monkey patch cx_Oracle to use oracledb (thin mode, no client libraries required)
        if uri.startswith("oracle+") or uri.startswith("oracle://"):
            try:
                import oracledb  # type: ignore[import-not-found]

                # SQLAlchemy's cx_oracle dialect checks for version >= 8.
                # oracledb 2.x to 4.x report a version below 8 there, so
                # advertise a compatible version.  oracledb 26.x already
                # reports a version SQLAlchemy accepts, and its `version`
                # attribute is a string.
                # Only do this for the cx_oracle dialect: the native
                # `oracle+oracledb` dialect gates features on the real version,
                # so it gets that back even after an earlier cx_oracle source
                # in the same process.
                major = int(oracledb.__version__.split(".", 1)[0])
                if major < 5:
                    oracledb.version = (  # ty: ignore[invalid-assignment]
                        "8.3.0"
                        if scheme in ("oracle", "oracle+cx_oracle")
                        else oracledb.__version__
                    )
                sys.modules["cx_Oracle"] = oracledb
            except ImportError:
                # oracledb not installed, will fail later with a clear error
                pass

        # Process Snowflake private key authentication
        if uri.startswith("snowflake://"):
            parsed_uri = urlparse(uri)
            query_params = parse_qs(parsed_uri.query)

            if "private_key" in query_params:
                from dlt.common.libs.cryptography import decode_private_key

                private_key = query_params["private_key"][0]
                passphrase = query_params.get("private_key_passphrase", [None])[0]
                decoded_key = decode_private_key(private_key, passphrase)

                query_params["private_key"] = [base64.b64encode(decoded_key).decode()]
                if "private_key_passphrase" in query_params:
                    del query_params["private_key_passphrase"]

                # Rebuild URI
                uri = parsed_uri._replace(
                    query=urlencode(query_params, doseq=True)
                ).geturl()

        # clickhouse://<username>:<password>@<host>:<port>?secure=<secure>
        if uri.startswith("clickhouse://"):
            parsed_uri = urlparse(uri)

            query_params = parse_qs(parsed_uri.query)

            if "http_port" in query_params:
                del query_params["http_port"]

            if "secure" not in query_params:
                query_params["secure"] = ["1"]

            uri = parsed_uri._replace(
                scheme="clickhouse+native",
                query=urlencode(query_params, doseq=True),
            ).geturl()

        if uri.startswith("db2://"):
            uri = uri.replace("db2://", "db2+ibm_db://")

        if uri.startswith("spanner://"):
            parsed_uri = urlparse(uri)
            query_params = parse_qs(parsed_uri.query)

            project_id_param = query_params.get("project_id")
            instance_id_param = query_params.get("instance_id")
            database_param = query_params.get("database")

            cred_path = query_params.get("credentials_path")
            cred_base64 = query_params.get("credentials_base64")

            if not project_id_param or not instance_id_param or not database_param:
                raise ValueError(
                    "project_id, instance_id and database are required in the URI to get data from Google Spanner"
                )

            project_id = project_id_param[0]
            instance_id = instance_id_param[0]
            database = database_param[0]

            if not cred_path and not cred_base64:
                raise ValueError(
                    "credentials_path or credentials_base64 is required in the URI to get data from Google Spanner"
                )

            if cred_path:
                credentials_path = cred_path[0]

                def spanner_credentials():
                    from google.auth import load_credentials_from_file

                    credentials, _ = load_credentials_from_file(credentials_path)
                    return credentials

            else:
                credentials_info = json.loads(
                    base64.b64decode(cast(List[str], cred_base64)[0]).decode("utf-8")
                )

                def spanner_credentials():
                    from google.auth import load_credentials_from_dict

                    credentials, _ = load_credentials_from_dict(credentials_info)
                    return credentials

            uri = f"spanner+spanner:///projects/{project_id}/instances/{instance_id}/databases/{database}"

            def eng_callback(engine):
                """Mark the Spanner SQLAlchemy engine as read-only for extraction."""
                from sqlalchemy import event

                # Provide the configured credentials on each connection rather than
                # through process-global GOOGLE_APPLICATION_CREDENTIALS.
                def do_connect(dialect, conn_rec, cargs, cparams):
                    cparams["credentials"] = spanner_credentials()

                event.listen(engine, "do_connect", do_connect)
                return engine.execution_options(read_only=True)

            engine_adapter_callback = eng_callback

        # The `sslmode` of a `cratedb://` URI, from which the ODBC backends derive
        # the driver's, where the rewrite below leaves the dialect only on or off.
        cratedb_sslmode: str | None = None
        if uri.startswith(("cratedb://", "crate://")):
            # CrateDB's SQLAlchemy dialect uses the `crate://` protocol scheme,
            # but we would like to harmonize on `cratedb://` across the board.
            # https://github.com/bruin-data/bruin/issues/1640

            # Rewrite parameter `sslmode` to `ssl` for the canonical scheme only;
            # the `crate://` dialect handles `sslmode` itself.
            parsed_uri = urlparse(uri)
            query_params = parse_qs(parsed_uri.query)
            if uri.startswith("cratedb://") and "sslmode" in query_params:
                from omniload.source.sql_database.odbc import known_sslmode

                # Refused here, before reflection connects: the rewrite takes any
                # other mode as no TLS, and would send the password in plaintext.
                cratedb_sslmode = known_sslmode(
                    query_params.pop("sslmode")[0], "The source URI's 'sslmode'"
                )
                # The HTTP client cannot negotiate TLS, so `allow` and `prefer` go
                # without it.
                ssl = cratedb_sslmode in ("require", "verify-ca", "verify-full")
                query_params["ssl"] = [str(ssl).lower()]

            # The CrateDB dialect formats `host:port` itself without bracketing
            # IPv6 literals, so pass it the bracketed server explicitly.
            hostname = parsed_uri.hostname or ""
            if ":" in hostname and "servers" not in query_params:
                query_params["servers"] = [
                    f"{host_for_url(hostname)}:{parsed_uri.port or 4200}"
                ]

            # Rebuild URI
            uri = parsed_uri._replace(
                scheme="crate", query=urlencode(query_params, doseq=True)
            ).geturl()

        from dlt.common.libs.sql_alchemy import (
            Engine,
            MetaData,
        )
        from dlt.sources.sql_database.schema_types import (
            ReflectionLevel,
            SelectAny,
            Table,
            TTypeAdapter,
        )
        from sqlalchemy import Column
        from sqlalchemy import types as sa

        from omniload.codec.filter import table_adapter_exclude_columns
        from omniload.codec.masking import masked_column_hints
        from omniload.source.sql_database.callbacks import (
            chained_query_adapter_callback,
            custom_query_variable_subsitution,
            limit_callback,
            type_adapter_callback,
        )
        from omniload.source.sql_database.loader import (
            loader_class,
            reflected_columns_loader,
        )

        query_adapters = []
        if kwargs.get("sql_limit"):
            query_adapters.append(
                limit_callback(kwargs["sql_limit"], kwargs.get("incremental_key"))
            )

        defer_table_reflect = False
        sql_backend = kwargs.get("sql_backend", "sqlalchemy")
        if table.startswith("query:"):
            # Read through the engine whatever backend is named, so the named one's
            # package and driver manager are not asked for.
            sql_backend = "sqlalchemy"
        if is_exasol and sql_backend not in EXASOL_ENGINE_BACKENDS:
            raise ValidationError(
                f"Exasol cannot be read with --sql-backend {sql_backend}: it supports "
                "only the pyarrow and sqlalchemy backends. adbcbridge, arrow_odbc and "
                "connectorx read over a connection of their own, outside the session "
                "omniload sets to UTC, which would load TIMESTAMP WITH LOCAL TIME ZONE "
                "values shifted."
            )
        backend_kwargs: Dict[str, Any] | None = None
        if sql_backend in ("adbcbridge", "arrow_odbc"):
            # SQLAlchemy reflects and compiles, the ODBC driver reads, Arrow batches
            # come out. Registered with dlt on first use so the optional dependency
            # is only needed when selected.
            if sql_backend == "adbcbridge":
                from omniload.source.sql_database.adbcbridge import register
            else:
                from omniload.source.sql_database.arrow_odbc import register

            register()
            if kwargs.get("sql_odbc_uri"):
                backend_kwargs = {"odbc_uri": kwargs["sql_odbc_uri"]}
            elif cratedb_sslmode:
                backend_kwargs = {"sslmode": cratedb_sslmode}
        if table.startswith("query:"):
            if kwargs.get("sql_limit"):
                raise ValueError(
                    "sql_limit is not supported for custom queries, please apply the limit in the query instead"
                )

            defer_table_reflect = True
            query_value = table.split(":", 1)[1]

            TableBackend: TypeAlias = Literal[
                "sqlalchemy", "pyarrow", "pandas", "connectorx"
            ]
            TQueryAdapter: TypeAlias = Callable[[SelectAny, Table], SelectAny]
            from dlt.common.typing import TDataItem

            # this is a very hacky version of the table_rows function. it is built this way to go around the dlt's table loader.
            # I didn't want to write a full fledged sqlalchemy source for now, and wanted to benefit from the existing stuff to begin with.
            # this is by no means a production ready solution, but it works for now.
            # the core idea behind this implementation is to create a mock table instance with the columns that are absolutely necessary for the incremental load to work.
            # the table loader will then use the query adapter callback to apply the actual query and load the rows.
            def table_rows(
                engine: Engine,
                table: Union[Table, str],
                metadata: MetaData,
                chunk_size: int,
                backend: TableBackend,
                incremental: Optional[Incremental[Any]] = None,
                reflection_level: ReflectionLevel = "minimal",
                table_adapter_callback: Optional[Callable[[Table], None]] = None,
                backend_kwargs: Dict[str, Any] = None,  # type: ignore
                type_adapter_callback: Optional[TTypeAdapter] = None,
                included_columns: Optional[List[str]] = None,
                excluded_columns: Optional[
                    List[str]
                ] = None,  # Added for dlt 1.16.0 compatibility
                query_adapter_callback: Optional[TQueryAdapter] = None,
                resolve_foreign_keys: bool = False,
                table_loader_class: Optional[Type[BaseTableLoader]] = None,
            ) -> Iterator[TDataItem]:
                """Load custom-query rows through a synthetic dlt SQL table."""
                hints = {
                    "columns": [],
                }
                cols = []

                if incremental:
                    switchDict: dict[type, type[sa.TypeEngine[Any]]] = {
                        int: sa.INTEGER,
                        Decimal: sa.Numeric,
                        float: sa.Float,
                        str: sa.String,
                        datetime: sa.TIMESTAMP,
                        date: sa.DATE,
                        time: sa.TIME,
                        pendulum.Date: sa.DATE,
                        pendulum.DateTime: sa.TIMESTAMP,
                    }

                    if incremental.last_value is not None:
                        cursor_type = type(incremental.last_value)
                        if cursor_type not in switchDict:
                            raise ValidationError(
                                f"The stored value of cursor column "
                                f"'{incremental.cursor_path}' has type "
                                f"{cursor_type.__name__}, which a query: source "
                                f"cannot resume from. Use an integer, decimal, "
                                f"float, string, date, time or timestamp cursor "
                                f"column."
                            )
                        cols.append(
                            Column(
                                incremental.cursor_path,
                                switchDict[cursor_type],
                            )
                        )
                    else:
                        cols.append(Column(incremental.cursor_path, sa.TIMESTAMP))

                table = Table(
                    "query_result",
                    metadata,
                    *cols,
                )

                from dlt.sources.sql_database.helpers import TableLoader

                loader = TableLoader(
                    engine,
                    backend,
                    table,
                    hints["columns"],  # type: ignore
                    incremental=incremental,
                    chunk_size=chunk_size,
                    query_adapter_callback=query_adapter_callback,
                )
                try:
                    yield from loader.load_rows(backend_kwargs)
                finally:
                    if getattr(engine, "may_dispose_after_use", False):
                        engine.dispose()

            # override the query adapters, the only one we want is the one here in the case of custom queries
            query_adapters = [custom_query_variable_subsitution(query_value, kwargs)]

        credentials = ConnectionStringCredentials(uri)
        if uri.startswith("mssql://"):
            parsed_uri = urlparse(uri)
            params = parse_qs(parsed_uri.query)
            params = {k.lower(): v for k, v in params.items()}
            if params.get("authentication") == ["ActiveDirectoryAccessToken"]:
                import pyodbc
                from sqlalchemy import create_engine

                from omniload.target.mssql import MSSQL_COPT_SS_ACCESS_TOKEN
                from omniload.util.auth import serialize_azure_token
                from omniload.util.time import handle_datetimeoffset

                cfg = {
                    "DRIVER": params.get("driver", ["ODBC Driver 18 for SQL Server"])[
                        0
                    ],
                    "SERVER": f"{parsed_uri.hostname},{parsed_uri.port or 1433}",
                    "DATABASE": parsed_uri.path.lstrip("/"),
                }
                for k, v in params.items():
                    if k.lower() not in ["driver", "authentication", "connect_timeout"]:
                        cfg[k.upper()] = v[0]

                token = serialize_azure_token(parsed_uri.password)
                dsn = ";".join([f"{k}={v}" for k, v in cfg.items()])

                def creator():
                    """Create an MSSQL pyodbc connection using an Azure access token."""
                    connection = pyodbc.connect(
                        dsn,
                        autocommit=True,
                        timeout=kwargs.get("connect_timeout", 30),
                        attrs_before={
                            MSSQL_COPT_SS_ACCESS_TOKEN: token,
                        },
                    )
                    connection.add_output_converter(-155, handle_datetimeoffset)
                    return connection

                credentials = create_engine(
                    "mssql+pyodbc://",
                    creator=creator,
                )

        # The reflected hints of the masked columns that take another type below.
        # The loader reads `retyped` when the load starts, so it is filled by then.
        masks = kwargs.get("mask") or []
        retyped: Dict[str, Any] = {}
        table_loader_class = (
            reflected_columns_loader(sql_backend, retyped)
            if masks
            else loader_class(sql_backend)
        )

        from dlt.sources import sql_database

        original_table_rows = None
        if table.startswith("query:"):
            original_table_rows = sql_database.table_rows
            sql_database.table_rows = table_rows  # ty: ignore[invalid-assignment]

        try:
            builder_res = self.table_builder(
                credentials=credentials,
                schema=table_fields.schema or "",
                table=table_fields.table,
                incremental=incremental,
                backend=sql_backend,
                backend_kwargs=backend_kwargs,
                chunk_size=kwargs.get("page_size", None),
                reflection_level=kwargs.get("sql_reflection_level", None),
                query_adapter_callback=chained_query_adapter_callback(query_adapters),
                type_adapter_callback=type_adapter_callback,
                table_adapter_callback=table_adapter_exclude_columns(
                    kwargs.get("sql_exclude_columns", [])
                ),
                defer_table_reflect=defer_table_reflect,
                engine_adapter_callback=engine_adapter_callback,
                table_loader_class=table_loader_class,
            )
        finally:
            # sql_table captures the loader while building the resource, so the
            # custom query keeps its loader after the module attribute is restored.
            if original_table_rows is not None:
                sql_database.table_rows = original_table_rows

        builder_res.max_table_nesting = 0

        # dlt declares each reflected type on the resource, and loads the data as it.
        # A masked column takes the type of the mask's result instead, unless the user
        # typed it with `--columns`. Edited in place, as dlt allows: `apply_hints`
        # leaves the precision of the old type on the new one before dlt 1.32.
        if masks:
            columns = builder_res.columns or {}
            typed = kwargs.get("column_types") or {}
            untyped = {name: columns[name] for name in columns if name not in typed}
            for name, hint in masked_column_hints(untyped, masks).items():
                retyped[name] = columns[name]
                columns[name] = hint

        return builder_res
