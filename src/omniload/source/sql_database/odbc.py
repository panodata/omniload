"""ODBC connection strings for the SQL backends that read through an ODBC driver.

Derives the connection string from the source URI for the database families whose
ODBC drivers omniload's container image carries (PostgreSQL, Microsoft SQL Server),
plus CrateDB over its PostgreSQL wire protocol and MySQL. Any other database, or a
non-standard driver registration, is reached by giving the connection string
explicitly with ``--sql-odbc-uri``.
"""

from __future__ import annotations

import os
import re
import typing as t

from sqlalchemy.engine import URL, make_url
from sqlalchemy.util import asbool

from omniload.error import ValidationError

#: Registered ODBC driver name per database family, overridable with
#: ``OMNILOAD_ODBC_DRIVER_<FAMILY>`` (a registered name or a path to the driver
#: library). The defaults are the names Debian's ``odbc-postgresql`` and
#: Microsoft's ``msodbcsql18`` packages register, which is what the omniload
#: container image installs.
DEFAULT_DRIVERS: dict[str, str] = {
    "postgresql": "PostgreSQL Unicode",
    "cratedb": "PostgreSQL Unicode",
    "mssql": "ODBC Driver 18 for SQL Server",
    "mysql": "MySQL ODBC 9.4 Unicode Driver",
}

#: CrateDB's PostgreSQL wire protocol listens on 5432; ``crate://`` URIs name
#: the HTTP port (4200) instead, so a CrateDB URI with the HTTP port, or no
#: port at all, maps to the wire-protocol port.
CRATEDB_HTTP_PORT = 4200
CRATEDB_PG_PORT = 5432

#: Query keywords with which a dialect's driver connects to another server or
#: database, or as another user, than the rest of the URI names: libpq's (psycopg2
#: also takes ``database`` and ``dsn``, psycopg 3 ``conninfo``), the CrateDB HTTP
#: client's and, for ``crate+psycopg://``, libpq's, PyMySQL's, mysqlclient's and MySQL
#: Connector/Python's, and pyodbc's. The derived string has no place for
#: them, so the driver would read elsewhere, or as someone else, than reflection did.
#: libpq's ``options`` can set a role. The PostgreSQL ``host`` and ``port`` are not
#: here, as the derivation takes them from the query.
OVERRIDING_KEYWORDS: dict[str, tuple[str, ...]] = {
    "postgresql": (
        "conninfo",
        "database",
        "dbname",
        "dsn",
        "hostaddr",
        "options",
        "password",
        "service",
        "user",
    ),
    "cratedb": (
        "conninfo",
        "database",
        "dbname",
        "host",
        "hostaddr",
        "jwt_token",
        "options",
        "password",
        "port",
        "servers",
        "service",
        "user",
        "username",
    ),
    # Connector/Python's `password1` to `password3` are the factors of signing in, and
    # `dns_srv` looks the host up. `named_pipe` connects to a local server on Windows,
    # and `init_command` can change the database or the role, as `options` can.
    "mysql": (
        "database",
        "db",
        "dns_srv",
        "host",
        "init_command",
        "named_pipe",
        "option_files",
        "passwd",
        "password",
        "password1",
        "password2",
        "password3",
        "port",
        "read_default_file",
        "read_default_group",
        "unix_socket",
        "user",
        "username",
    ),
    # pyodbc's dialect turns these into `Server`, `Database`, `UID` and `PWD`, or a
    # DSN, and a `port` here drops the address's port. Its other query keys reach
    # the driver much as they stand, as they do here.
    "mssql": ("database", "dsn", "host", "odbc_connect", "password", "port", "user"),
}

#: libpq's keywords for TLS, GSSAPI encryption and the ways of signing in, other than
#: ``sslmode``. psycopg hands them to libpq, and the derived string hands them to the
#: libpq under psqlodbc in its ``pqopt``, so that both connect alike. One that libpq
#: does not know fails the connection.
LIBPQ_SECURITY_KEYWORDS = (
    "channel_binding",
    "gssdelegation",
    "gssencmode",
    "gsslib",
    "krbsrvname",
    "oauth_client_id",
    "oauth_client_secret",
    "oauth_issuer",
    "oauth_scope",
    "passfile",
    "require_auth",
    "requirepeer",
    "scram_client_key",
    "scram_server_key",
    "ssl_max_protocol_version",
    "ssl_min_protocol_version",
    "sslcert",
    "sslcertmode",
    "sslcompression",
    "sslcrl",
    "sslcrldir",
    "sslkey",
    "sslkeylogfile",
    "sslnegotiation",
    "sslpassword",
    "sslrootcert",
    "sslsni",
)

#: Query keywords for TLS or a way of signing in that the derived string cannot carry,
#: so the ODBC driver would connect without them: the CrateDB client's certificate,
#: and those of PyMySQL, mysqlclient and MySQL Connector/Python, with any MySQL keyword
#: that starts with ``ssl`` or ``tls``. Those drivers differ in what checks a
#: certificate.
UNPROTECTED_KEYWORDS: dict[str, tuple[str, ...]] = {
    "cratedb": ("cert_file", "key_file"),
    "mysql": (
        "auth_plugin",
        "auth_plugin_map",
        "kerberos_auth_mode",
        "krb_service_principal",
        "oci_config_file",
        "oci_config_profile",
        "openid_token_file",
        "server_public_key",
        "server_public_key_path",
    ),
}
UNPROTECTED_PREFIXES: dict[str, tuple[str, ...]] = {"mysql": ("ssl", "tls")}

#: Query keywords the driver reads in any case, which the derived string leaves out:
#: SQL Server's ``Authentication`` signs in with Microsoft Entra ID, not as ``Uid``.
UNCARRIED_KEYWORDS: dict[str, tuple[str, ...]] = {"mssql": ("authentication",)}

#: The TLS modes libpq knows. psqlodbc before 18.00.0007 reads one of these in another
#: case, and most values it does not know, as ``disable``, and connects without TLS.
SSL_MODES = ("disable", "allow", "prefer", "require", "verify-ca", "verify-full")

#: libpq's mode for what a ``crate://`` URI's dialect does with its own ``sslmode``,
#: where the mode of that name would have libpq do less. The dialect connects over
#: HTTPS in every mode but ``disable``. In ``verify-ca`` and ``verify-full`` its client
#: checks the certificate and the host name, and in the others neither.
CRATEDB_CLIENT_SSL_MODES = {
    "allow": "require",
    "prefer": "require",
    "verify-ca": "verify-full",
}


def family_of_dialect(backend: str) -> str | None:
    """Name the database family of a SQLAlchemy dialect, if it is one known here."""
    if backend in ("postgresql", "postgres"):
        return "postgresql"
    if backend == "crate":
        return "cratedb"
    if backend == "mssql":
        return "mssql"
    if backend in ("mysql", "mariadb"):
        return "mysql"
    return None


def _family(url: URL, backend_name: str = "adbcbridge") -> str:
    """The database family of a source URI, or a refusal that names the override."""
    backend = url.get_backend_name()
    family = family_of_dialect(backend)
    if family is None:
        raise ValidationError(
            f"The '{backend_name}' SQL backend cannot derive an ODBC connection string "
            f"from a '{backend}://' URI. Pass the ODBC connection string explicitly with "
            "'--sql-odbc-uri' (for example 'Driver=<name or path>;Server=...;')."
        )
    return family


def _driver(family: str, url: URL) -> str:
    """The ODBC driver for a family: the override, an mssql URI's own, or the default."""
    override = os.environ.get(f"OMNILOAD_ODBC_DRIVER_{family.upper()}")
    if override:
        return override
    if family == "mssql":
        # The SQLAlchemy mssql URI carries the ODBC driver name already
        # (`?driver=ODBC+Driver+18+for+SQL+Server`), as omniload documents.
        driver = url.query.get("driver")
        if driver:
            return driver if isinstance(driver, str) else driver[0]
    return DEFAULT_DRIVERS[family]


def _keyword(key: str, value: t.Any, special: str = ";{}") -> str:
    """Render one ``key=value;`` pair, in braces if it holds a special character.

    ODBC ends a braced value at the first single ``}``, so one inside it is doubled.
    """
    text = str(value)
    if any(character in text for character in special):
        text = "{" + text.replace("}", "}}") + "}"
    return f"{key}={text};"


def _psqlodbc_name(key: str, value: t.Any) -> str:
    """Render a user or database name, which psqlodbc takes as it stands.

    A name is given bare, and one that would connect as another user or to another
    database is refused. A ``;`` ends the value. Braces around it are part of the name
    up to psqlodbc 18.00.0009 and are removed by its development version, so no
    spelling of a name that starts with ``{`` means the same to both.
    """
    text = str(value)
    if text.startswith("{") or ";" in text:
        name = "user" if key == "Uid" else "database"
        raise ValidationError(
            f"psqlodbc cannot be given the {name} name {text!r} in a connection "
            "string. Read the table with another SQL backend."
        )
    return f"{key}={text};"


def _psqlodbc_password(value: t.Any) -> str:
    """Render a password, which psqlodbc URL-decodes unless it is in braces."""
    return _keyword("Pwd", value, special=";{}%+")


def odbc_uri_from_url(
    url: URL | str,
    backend_name: str = "adbcbridge",
    text_cap: int | None = None,
    sslmode: str | None = None,
) -> str:
    """Derive an ODBC connection string from a SQLAlchemy URL.

    Mirrors the connection strings adbcBridge's compatibility matrix verifies
    for each family: ``Server``/``Port``/``Database``/``Uid``/``Pwd`` for
    psqlodbc (PostgreSQL and CrateDB), ``Server=host,port`` for the SQL Server
    driver, ``User``/``Password`` for MySQL Connector/ODBC. Query parameters of
    an ``mssql://`` URI other than ``driver`` are passed through
    (``TrustServerCertificate=yes``, ``Encrypt=no``, ...). A query that would have
    SQLAlchemy connect elsewhere or as someone else is refused: see
    ``OVERRIDING_KEYWORDS``, as is one for TLS or signing in that the string cannot
    carry: see ``UNPROTECTED_KEYWORDS``. psqlodbc is asked for TLS as libpq would be,
    where its own default is ``disable``: see ``_sslmode``. libpq's other keywords for
    TLS and signing in reach the libpq under psqlodbc: see ``LIBPQ_SECURITY_KEYWORDS``.

    ``text_cap`` is for a reader that takes the driver's description of a column at
    its word. psqlodbc describes text without a declared length as 8 KB or less, and
    the cap raises that. ``sslmode`` is the one of a ``cratedb://`` source URI, which
    the URL the dialect is given carries only as ``ssl``.
    """
    url = make_url(url) if isinstance(url, str) else url
    family = _family(url, backend_name)
    _refuse_overriding_keywords(url, family, backend_name)
    _refuse_unprotected_keywords(url, family, backend_name)
    if family == "mssql" and not (
        url.host or url.database or url.username or url.query
    ):
        # The router connects with an Azure access token through a bare
        # `mssql+pyodbc://` engine, whose address `localhost` would not be. A URI
        # that names no host but anything else reads from the local server, as
        # pyodbc's empty `Server` does.
        raise ValidationError(
            f"The '{backend_name}' SQL backend cannot connect with an Azure access "
            "token. Use a SQL login, '--sql-odbc-uri', or '--sql-backend pyarrow'."
        )
    driver = _driver(family, url)
    host = url.host or "localhost"
    port = url.port
    if family == "postgresql":
        host, port = _postgresql_address(url, backend_name)
    parts = ["Driver={" + driver + "};"]
    if family == "mssql":
        port = url.port or 1433
        parts.append(_keyword("Server", f"{host},{port}"))
        if url.database:
            parts.append(_keyword("Database", url.database))
        if url.username:
            parts.append(_keyword("Uid", url.username))
        if url.password:
            parts.append(_keyword("Pwd", url.password))
        for key, value in url.query.items():
            if key.lower() == "driver":
                continue
            parts.append(_keyword(key, value if isinstance(value, str) else value[0]))
        return "".join(parts)
    if family == "mysql":
        parts.append(_keyword("Server", host))
        parts.append(_keyword("Port", url.port or 3306))
        if url.database:
            parts.append(_keyword("Database", url.database))
        if url.username:
            parts.append(_keyword("User", url.username))
        if url.password:
            parts.append(_keyword("Password", url.password))
        return "".join(parts)
    # psqlodbc: PostgreSQL itself, and CrateDB over the PostgreSQL wire protocol.
    parts.append(_keyword("Server", host))
    if family == "cratedb":
        if port is None or port == CRATEDB_HTTP_PORT:
            port = CRATEDB_PG_PORT
        parts.append(_keyword("Port", port))
        parts.append(_psqlodbc_name("Database", url.database or "doc"))
        parts.append(_psqlodbc_name("Uid", url.username or "crate"))
    else:
        parts.append(_keyword("Port", port or 5432))
        if url.database:
            parts.append(_psqlodbc_name("Database", url.database))
        if url.username:
            parts.append(_psqlodbc_name("Uid", url.username))
    mode = _sslmode(url, sslmode)
    parts.append(_keyword("SSLmode", mode))
    settings = {
        key: str(_query_value(url, key))
        for key in LIBPQ_SECURITY_KEYWORDS
        if key in url.query
    }
    if family == "cratedb":
        root_certificate = _cratedb_root_certificate(url, mode)
        if root_certificate:
            settings["sslrootcert"] = root_certificate
    if settings:
        parts.append(_pqopt(settings))
    if url.password:
        parts.append(_psqlodbc_password(url.password))
    # psqlodbc on Windows turns each `\n` of a text value into `\r\n` unless told not to.
    parts.append(_keyword("LFConversion", 0))
    if text_cap is not None:
        parts.append(_keyword("MaxLongVarcharSize", text_cap))
        parts.append(_keyword("MaxVarcharSize", text_cap))
    return "".join(parts)


def _refuse_overriding_keywords(url: URL, family: str, backend_name: str) -> None:
    """Refuse a query that would have the dialect connect where the string does not.

    Keywords are matched as the dialects match them, in their own case, and those the
    driver reads in any case are matched in any case.
    """
    uncarried = UNCARRIED_KEYWORDS.get(family, ())
    found = sorted(
        key
        for key in url.query
        if (key in OVERRIDING_KEYWORDS[family] or key.lower() in uncarried)
        and not (family == "cratedb" and key == "servers" and _names_own_server(url))
    )
    if found:
        names = ", ".join(f"'{key}'" for key in found)
        raise ValidationError(
            f"The '{backend_name}' SQL backend cannot derive an ODBC connection string "
            f"from a source URI whose query sets {names}, which SQLAlchemy connects "
            "with and the derived string cannot carry. Give the user, password, host "
            "and database in the URI itself, or pass the ODBC connection string "
            "explicitly with '--sql-odbc-uri'."
        )


def _names_own_server(url: URL) -> bool:
    """Whether a CrateDB ``servers`` names the URI's own host and port.

    The router adds one for an IPv6 host, in brackets and in lower case, which the
    dialect does not add itself. It connects where the derived string does. A URI
    without a host names no server of its own.
    """
    if not url.host:
        return False
    host = f"[{url.host}]" if ":" in url.host else url.host
    own = f"{host}:{url.port or CRATEDB_HTTP_PORT}"
    return (_query_value(url, "servers") or "").lower() == own.lower()


def _refuse_unprotected_keywords(url: URL, family: str, backend_name: str) -> None:
    """Refuse a query that asks for TLS or a way of signing in the string cannot carry.

    Keywords are matched in their own case, as the drivers take them.
    """
    keywords = UNPROTECTED_KEYWORDS.get(family, ())
    prefixes = UNPROTECTED_PREFIXES.get(family, ())
    found = sorted(
        key
        for key in url.query
        if key in keywords or (prefixes and key.startswith(prefixes))
    )
    if found:
        names = ", ".join(f"'{key}'" for key in found)
        raise ValidationError(
            f"The '{backend_name}' SQL backend cannot derive an ODBC connection string "
            f"from a source URI whose query sets {names}, for TLS or for signing in, "
            "which the derived string cannot carry: the ODBC driver would connect "
            "without it. Pass the ODBC connection string explicitly with "
            "'--sql-odbc-uri'."
        )


def _pqopt(settings: dict[str, str]) -> str:
    """Render libpq keywords as psqlodbc's ``pqopt``, which it hands to libpq.

    Each value is quoted as libpq reads it. The braces keep psqlodbc from URL-decoding
    the value, and a ``}`` inside them is doubled.
    """
    quoted = {
        key: value.replace("\\", "\\\\").replace("'", "\\'")
        for key, value in settings.items()
    }
    text = " ".join(f"{key}='{value}'" for key, value in quoted.items())
    return "pqopt={" + text.replace("}", "}}") + "};"


def _uses_cratedb_client(url: URL) -> bool:
    """Whether the dialect connects over HTTP, with CrateDB's client.

    ``crate+psycopg://`` connects with libpq, whose keywords are its own.
    """
    return url.get_backend_name() == "crate" and url.get_driver_name() != "psycopg"


def _cratedb_root_certificate(url: URL, mode: str) -> str | None:
    """The CAs the CrateDB client checks a certificate with, as libpq names them.

    Its ``ca_cert``, else the ``REQUESTS_CA_BUNDLE`` it also reads, else the system's,
    which libpq takes only to check the host name as well.
    """
    if not _uses_cratedb_client(url) or mode not in ("verify-ca", "verify-full"):
        return None
    bundle = _query_value(url, "ca_cert") or os.environ.get("REQUESTS_CA_BUNDLE")
    if bundle:
        return bundle
    return "system" if mode == "verify-full" else None


def _query_value(url: URL, key: str) -> str | None:
    """A query value, with the values of a repeated key joined by commas."""
    value = url.query.get(key)
    if value is None or isinstance(value, str):
        return value
    return ",".join(value)


def _sslmode(url: URL, sslmode: str | None = None) -> str:
    """TLS as libpq would ask for it: as the source URI says, else as ``PGSSLMODE``
    says, else where the server offers it.

    psqlodbc's own default is to never ask, and it reads no environment. A CrateDB URI
    may ask with ``ssl=true``, with which its client checks the certificate and the
    host name: ``verify-full``. So does the router for a ``cratedb://`` URI whose
    ``sslmode`` asks for TLS, which ``sslmode`` here then carries. The client takes
    ``verify_ssl_cert`` from a URI as text, which is true. A ``sslmode`` in a
    ``crate://`` URI's own query is what its dialect makes of it: see
    ``CRATEDB_CLIENT_SSL_MODES``. As libpq does, a ``sslrootcert`` of ``system`` asks
    for ``verify-full`` too.
    """
    query_mode = _query_value(url, "sslmode")
    checked = url.get_backend_name() == "crate" and not query_mode and _cratedb_ssl(url)
    sslmode = sslmode or query_mode
    if sslmode and not checked:
        mode = known_sslmode(sslmode, "The source URI's 'sslmode'")
        if query_mode and _uses_cratedb_client(url):
            return CRATEDB_CLIENT_SSL_MODES.get(mode, mode)
        return mode
    environment = os.environ.get("PGSSLMODE")
    environment = known_sslmode(environment, "PGSSLMODE") if environment else None
    if checked:
        return "verify-full"
    root_certificate = _query_value(url, "sslrootcert")
    if (root_certificate or os.environ.get("PGSSLROOTCERT")) == "system":
        return environment or "verify-full"
    return environment or "prefer"


def _cratedb_ssl(url: URL) -> bool:
    """Whether a CrateDB URI asks for TLS with ``ssl``, read as its dialect does."""
    ssl = _query_value(url, "ssl")
    try:
        return asbool(ssl)
    except ValueError as exc:
        raise ValidationError(
            f"The source URI's 'ssl' is {ssl!r}, which is neither true nor false."
        ) from exc


def known_sslmode(sslmode: str, origin: str) -> str:
    """A TLS mode in the lower case psqlodbc reads, or a refusal.

    Older releases of psqlodbc take most unknown modes as ``disable``, and so would
    the router for CrateDB's dialect.
    """
    mode = sslmode.lower()
    if mode not in SSL_MODES:
        raise ValidationError(
            f"{origin} is {sslmode!r}, which is not one of {', '.join(SSL_MODES)}. "
            "An unknown mode could connect without TLS."
        )
    return mode


def _postgresql_address(url: URL, backend_name: str) -> tuple[str, int | str | None]:
    """The host and port, which a PostgreSQL URI may also give in its query string.

    As SQLAlchemy reads them: ``?host=name&port=6432``, ``?host=name:6432``, or a
    directory with the server's socket in place of a host name.
    """
    host = _query_value(url, "host")
    port = _query_value(url, "port")
    if "," in (host or "") + (port or "") + (url.host or ""):
        raise ValidationError(
            f"The '{backend_name}' SQL backend cannot derive an ODBC connection string "
            "for several hosts. Pass the ODBC connection string explicitly with "
            "'--sql-odbc-uri'."
        )
    if host and port is None:
        match = re.fullmatch(r"([a-zA-Z0-9\-.]*):(\d+)", host)
        if match:
            host, port = match.groups()
    return host or url.host or "localhost", port or url.port


# unixODBC answers IM002 ("Data source name not found and no default driver
# specified") for an unknown Driver= name, 01000 "Can't open lib" for a library
# path that does not load; iODBC on macOS uses the same SQLSTATEs.
_MISSING_DRIVER_MARKERS = (
    "IM002",
    "Can't open lib",
    "can't open lib",
    "no default driver",
)


def looks_like_missing_driver(exc: BaseException) -> bool:
    """Whether the driver manager's error says it could not load the driver."""
    text = str(exc)
    return any(marker in text for marker in _MISSING_DRIVER_MARKERS)


def missing_driver_error(
    exc: BaseException, family: str | None, given: bool = False
) -> ValidationError:
    """Point at the settings that name a driver, whatever the driver manager said.

    ``given`` says the connection string came from the user, who is then not told
    to pass one.
    """
    remedies = ["Register it in odbcinst.ini"]
    if family and not given:
        remedies.append(f"point OMNILOAD_ODBC_DRIVER_{family.upper()} at its library")
    if not given:
        remedies.append(
            "pass a complete connection string with --sql-odbc-uri / "
            "OMNILOAD_SQL_ODBC_URI"
        )
    else:
        remedies.append("check the driver named in the connection string")
    return ValidationError(
        "The ODBC driver manager could not load the driver for this source "
        f"({exc}). {', '.join(remedies[:-1])}, or {remedies[-1]}."
    )
