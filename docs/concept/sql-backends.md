(sql-backends)=

# SQL backends

For SQL sources, omniload reflects the table with SQLAlchemy and then reads its
rows through one of dlt's table-loader backends, selected with
`--sql-backend`:

| Backend | Rows arrive as | Connection | Notes |
|---|---|---|---|
| `sqlalchemy` | Python rows | the SQLAlchemy driver in the source URI | The one `scd2` and `query:` sources use. |
| `pyarrow` | Arrow tables built from Python rows | the SQLAlchemy driver | The default for most sources. |
| `connectorx` | Arrow tables | ConnectorX, from the source URI | Needs `connectorx`. |
| `adbcbridge` | Arrow record batches straight from the database's ODBC driver | [adbcBridge], an ADBC driver over ODBC | Needs `omniload[adbcbridge]` and an ODBC driver manager. |
| `arrow_odbc` | Arrow record batches straight from the database's ODBC driver | [arrow-odbc], a generic ODBC reader | Needs `omniload[arrow-odbc]` and an ODBC driver manager. |

Whatever the backend, SQLAlchemy still builds the query, so `--incremental-key`,
`--interval-start`/`--interval-end`, `--sql-limit` and `--sql-exclude-columns`
work the same way for all of them, and the `append` and `merge` strategies keep
their cursor state as usual. `arrow_odbc` refuses some types of column as the
`--incremental-key`, whatever the strategy, as its section says.

## Large decimals

A decimal column that declares no precision, such as a PostgreSQL `NUMERIC` or an Oracle
`NUMBER`, loads with the default precision of the destination. For most destinations,
DuckDB and PostgreSQL among them, that is `DECIMAL(38, 9)`: 29 digits before the decimal
point and 9 after it. The same goes for a text column loaded with
`--columns "amount:decimal"`.

With the `pyarrow` and `arrow_odbc` backends, a number that needs more digits on either
side fails the read. Zeros at the end of its decimals do not count. `adbcbridge` does the
same for a PostgreSQL `NUMERIC`. With the `sqlalchemy` backend and `query:`
sources, such a number fails the load if the destination loads from Parquet files, which
is the default for Athena, BigQuery, Databricks, DuckDB, S3 and Snowflake, among others.
ClickHouse and PostgreSQL load from another format. They get all digits, and cut or round
the decimals themselves. With `--loader-file-format insert_values`, DuckDB reads one of
more than 38 digits as a floating-point number. SQLite and Turso store a decimal with a
fraction, or an integer beyond 64 bits, as one, from every backend, which keeps about 15
digits, also if the number fits its type. Load such a column as text to keep every digit,
with `sqlalchemy` or `arrow_odbc`:

```shell
omniload ingest \
    --source-uri 'postgresql://user:password@localhost:5432/shop' \
    --source-table 'public.transfers' \
    --dest-uri 'duckdb:///warehouse.duckdb' \
    --dest-table 'shop.transfers' \
    --sql-backend sqlalchemy \
    --columns 'amount:text'
```

If the destination table exists, add `--full-refresh`, since the type of its column
changes.

## `adbcbridge`: ADBC over ODBC

```shell
pip install 'omniload[adbcbridge]'
```

A `mssql://` source needs the `odbc` extra as well, since SQLAlchemy reflects the
table through pyodbc: `pip install 'omniload[adbcbridge,odbc]'`.

The `adbcbridge` backend executes the compiled query through the database's
ODBC driver via [adbcBridge] and yields Arrow record batches without a Python
row in between. It needs an ODBC driver manager (unixODBC on Linux and macOS,
the built-in one on Windows) and the database's ODBC driver. The omniload
container image already ships unixODBC with the PostgreSQL (`psqlodbc`) and
Microsoft SQL Server (`msodbcsql18`) drivers, so these two need nothing more:

```shell
omniload ingest \
    --source-uri 'postgresql://user:password@localhost:5432/shop' \
    --source-table 'public.orders' \
    --dest-uri 'duckdb:///warehouse.duckdb' \
    --dest-table 'shop.orders' \
    --sql-backend adbcbridge
```

```shell
omniload ingest \
    --source-uri 'mssql://user:password@localhost:1433/shop?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes' \
    --source-table 'dbo.orders' \
    --dest-uri 'duckdb:///warehouse.duckdb' \
    --dest-table 'shop.orders' \
    --sql-backend adbcbridge
```

### What to expect

- Column types come from the ODBC driver's description of the result, at the
  precision the column declares: a PostgreSQL `TIMESTAMP(0)` arrives as a
  second-precision timestamp, `TIMESTAMPTZ(3)` as milliseconds with a UTC zone.
- PostgreSQL's ODBC driver changes some values, so the backend reads those columns as
  text and parses them. An infinite date or timestamp loads as the first or last one
  Python has, such as `9999-12-31`, as with `pyarrow`. A `bit(n)` is text, and an array
  is JSON, with the elements of the `arrow_odbc` backend. A `numeric` without a declared precision has 38 digits, 9 of them decimals.
- A PostgreSQL value without a counterpart fails the read: a date or timestamp before
  the year 1 or after 9999, a `numeric` that is `NaN`, infinite or has more digits than
  its column, and a `time` of `24:00:00`. Select such a column as text in a query, which
  is read with the `sqlalchemy` backend:
  `--source-table 'query:SELECT id, day::text AS day FROM public.orders'`.
- Some PostgreSQL types load in another form than with `pyarrow`: a `real` has the
  digits of its 32-bit value (`0.10000000149011612` for `0.1`), `money` is a
  floating-point number, which can round an amount of more than 15 digits, an `xid` is a
  number, a `uuid` is in upper case, the JSON literal `null` stays one, and an `interval`
  keeps its calendar units.
- `--page-size` sets the Arrow batch size the driver hands back.
- An ODBC driver the driver manager cannot find fails before the first row.
  Register it in `odbcinst.ini`, or point `OMNILOAD_ODBC_DRIVER_<FAMILY>` or the
  `Driver` of a `--sql-odbc-uri` at its library. The variable has no effect on a
  connection string given with `--sql-odbc-uri`.
- `scd2` is rejected with this backend, as with `pyarrow` and `connectorx`:
  dlt computes the row hash SCD2 needs only for Python rows. A `query:` source
  is read with `sqlalchemy` whatever backend is named.
- adbcBridge's [compatibility matrix] records, per database and ODBC driver,
  what the route reads and writes correctly.

## `arrow_odbc`: arrow-odbc

```shell
pip install 'omniload[arrow-odbc]'
```

A `mssql://` source needs the `odbc` extra as well, since SQLAlchemy reflects the
table through pyodbc: `pip install 'omniload[arrow-odbc,odbc]'`.

The `arrow_odbc` backend runs the query through the database's ODBC driver via
[arrow-odbc] and yields Arrow record batches without a Python row in between. Like
`adbcbridge`, it needs an ODBC driver manager and the database's ODBC driver, and
the omniload container image has both for PostgreSQL and Microsoft SQL Server:

```shell
omniload ingest \
    --source-uri 'mssql://user:password@localhost:1433/shop?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes' \
    --source-table 'dbo.orders' \
    --dest-uri 'duckdb:///warehouse.duckdb' \
    --dest-table 'shop.orders' \
    --sql-backend arrow_odbc
```

```shell
omniload ingest \
    --source-uri 'postgresql://user:password@localhost:5432/shop' \
    --source-table 'public.orders' \
    --dest-uri 'duckdb:///warehouse.duckdb' \
    --dest-table 'shop.orders' \
    --sql-backend arrow_odbc
```

It is tested with CrateDB, Microsoft SQL Server and PostgreSQL. Any other database
is reached with `--sql-odbc-uri`, or with a `mysql://` URI, and is untested; see
{ref}`odbc-connection-string`.

### What to expect from `arrow_odbc`

- Values and column types are those of the `pyarrow` backend, except where this list
  says otherwise. Timestamps have microseconds, so the seventh digit of a SQL Server
  `datetime2` is cut.
- Time-zone-aware columns load as UTC instants. On a database other than the tested
  ones, such a column is refused if its driver returns it without a zone. A MySQL
  `TIMESTAMP` is reflected without a zone, so it loads as the wall time of the
  session's zone.
- An incremental cursor value is sent as ISO 8601 text, such as
  `2024-02-29T13:45:10.000`. A database other than the tested ones has to accept that
  for the type of the column.
- Some types load in the form the database writes them. In PostgreSQL, an `interval`
  keeps its calendar units (`1 year 2 mons`), a range (`[1,5)`) and an `hstore`
  (`"a"=>"1"`) are text. A `time` of `24:00:00` stays `24:00:00`, where `pyarrow`
  loads midnight. In the column of `--incremental-key` it fails the read, since the
  stored position would be midnight. A `timetz` of `24:00:00` fails the read, or stays
  text under `--sql-reflection-level minimal`. A `timetz` loads without its offset, as
  with `pyarrow`, and is refused as the `--incremental-key`, since later runs would
  skip rows. JSON keeps its spacing, and a JSON string such as `"123"` stays a string,
  where `pyarrow` loads the number `123`. In an array, `bytea` is hexadecimal text, an
  infinite date is `"infinity"`, and a floating-point `NaN` or infinity is the string
  `"NaN"` or `"Infinity"`, where `pyarrow` loads `null`.
- A column over a PostgreSQL domain has no type from dlt. An integer keeps the width
  of the domain's type (`smallint`, `integer` or `bigint`). A numeric is text, as the
  backend selects it to keep `NaN` and every digit, and an array is JSON text.
  `pyarrow` takes a type from the values it reads instead. A domain over
  `timestamptz` loads in UTC, where `pyarrow` keeps the session's offset of the same
  instant.
- In CrateDB, a `GEO_POINT` is text (`(1.0,2.0)`), a `GEO_SHAPE` is JSON text, a
  `BYTE` is text, and a `BIT` lacks its `B'...'` wrapper. A `NUMERIC` with more
  digits than a float holds is exact, where `pyarrow` loads it rounded. CrateDB
  reflects a `NUMERIC(p, s)` without its precision and scale, so it loads as
  `DECIMAL(38, 9)`, and a value with more digits on either side fails the read. Arrays, of objects too, and `FLOAT_VECTOR` columns
  are refused.
- Dates before the year 1 or after 9999 fail the read. So does a `NaN` in a `numeric`
  column, except under `--sql-reflection-level minimal` in one without a declared
  precision or with more than 38 digits or decimals, where it loads as the text `NaN`.
- With `--sql-reflection-level minimal`, most columns keep the type the ODBC driver
  gives them: an integer may have 32 bits, a PostgreSQL `boolean` is the text `1` or
  `0`, and JSON, an array, a `numeric` without a declared precision or with more than
  38 digits or decimals, and a time with an offset are text. An unsigned integer of up to 32 bits,
  such as SQL Server's `tinyint`, takes the next wider signed type; a 64-bit one keeps
  its type.
- A column that loads as text but sorts another way is refused as the
  `--incremental-key`, since later runs would skip rows: as text, `9` comes after
  `100`. Among them are a SQL Server `uniqueidentifier`, a PostgreSQL enum, `citext`,
  `interval`, `money` and a `numeric` over a domain, and under
  `--sql-reflection-level minimal` a `numeric` without a declared precision or with
  more than 38 digits or decimals. A
  PostgreSQL `uuid` or bit string sorts as its text does, and is accepted.
- A binary column, such as a SQL Server `rowversion` or a PostgreSQL `bytea`, is
  refused as the `--incremental-key`, since the backend cannot pass the stored position
  back to the database. The `pyarrow` backend can.
- A text column is accepted as the `--incremental-key` whatever its collation, and
  needs {ref}`one that sorts by code point <incremental-loading-text-key>`, as with the
  other backends.
- `--mask` hashes the text of a value, so a value that loads in another form than with
  `pyarrow` masks to another hash. An `interval` is text to a mask: `partial` keeps
  pieces of it, and a date mask reads one such as `13:45:10` as a time today, where
  both fail the run with `pyarrow`.
- `--page-size` sets the largest number of rows in an Arrow batch. Batches of a table
  with wide columns have fewer.
- `scd2` is rejected with this backend, and a `query:` source is read with
  `sqlalchemy`, as with `adbcbridge`.

:::{note}
A text or binary value may have up to 1 MiB. A larger one fails the read, and is never
cut. For text that is 1 MiB of UTF-8 on PostgreSQL and CrateDB outside Windows, and
1,048,576 UTF-16 units, about as many characters, on Windows and on any other
database.
Two read buffers hold at least a row each, with every column at its limit, and a load
whose buffers do not fit in memory fails. On CrateDB that goes for a `VARCHAR(n)` too,
whose length the driver does not learn. `--sql-exclude-columns` leaves wide columns
out, and the limits are set with `OMNILOAD_ARROW_ODBC_MAX_TEXT_SIZE` and
`OMNILOAD_ARROW_ODBC_MAX_BINARY_SIZE`. A connection string given with `--sql-odbc-uri`
needs `MaxVarcharSize` and `MaxLongVarcharSize` as well for PostgreSQL and CrateDB.
Without them, their driver describes long text as shorter than it is, and the read
fails.
:::

:::{tip}
The PostgreSQL driver collects the whole result in memory before it returns the first
row. For a large table, give the connection string with `--sql-odbc-uri`, as the
backend derives it, and add `UseDeclareFetch=1;`, which reads it in portions:

```text
Driver={PostgreSQL Unicode};Server=host;Port=5432;Database=db;Uid=u;SSLmode=prefer;Pwd=p;LFConversion=0;MaxLongVarcharSize=1048576;MaxVarcharSize=1048576;UseDeclareFetch=1;
```
:::

(odbc-connection-string)=

## The ODBC connection string

The `adbcbridge` and `arrow_odbc` backends derive the ODBC connection string from
the source URI:

| Source URI | ODBC connection string |
|---|---|
| `postgresql://u:p@host:5432/db?sslmode=require` | `Driver={PostgreSQL Unicode};Server=host;Port=5432;Database=db;Uid=u;SSLmode=require;Pwd=p;LFConversion=0;` |
| `mssql://u:p@host:1433/db?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes` | `Driver={ODBC Driver 18 for SQL Server};Server=host,1433;Database=db;Uid=u;Pwd=p;TrustServerCertificate=yes;` |
| `crate://crate@host:4200/` | `Driver={PostgreSQL Unicode};Server=host;Port=5432;Database=doc;Uid=crate;SSLmode=prefer;LFConversion=0;` |
| `mysql://u:p@host:3306/db` | `Driver={MySQL ODBC 9.4 Unicode Driver};Server=host;Port=3306;Database=db;User=u;Password=p;` |

CrateDB is reached over its PostgreSQL wire protocol, so a `crate://` URI that
names the HTTP port (4200), or no port, maps to port 5432; any other port is
taken as the wire-protocol port. The `mssql://` URI's own `driver` parameter
names the driver, and its other parameters (`TrustServerCertificate`,
`Encrypt`, ...) are passed through.

A URI whose query string sets the user, password, role, server or database is
refused, even to the value the rest of the URI gives, as SQLAlchemy would reflect
with it and the ODBC driver read without it: `user`, `password`, `dbname`,
`options`, `service` or `hostaddr` for PostgreSQL, `username`, `password`,
`jwt_token` or `servers` for CrateDB (except a `servers` that names the URI's own
host and port, as omniload adds for an IPv6 address), `user`, `password`, `db` or
`init_command` for MySQL, `host`, `user`, `password`, `database`, `Authentication`,
`odbc_connect` or `dsn` for SQL Server, and a few others. Give the user, password, host and database in the URI
itself, and anything else in the whole connection string with `--sql-odbc-uri`.

A URI whose query string asks for TLS or a way of signing in that the string cannot
carry is refused as well, as the ODBC driver would connect without it: any MySQL
parameter that starts with `ssl` or `tls` (`ssl_ca`, `ssl_verify_cert`, `ssl_mode`,
`tls_versions`, ...), MySQL's `auth_plugin`, `server_public_key` and the like, and
the `cert_file` and `key_file` of a CrateDB client certificate.

For PostgreSQL and CrateDB:

- TLS is asked for as libpq would ask for it. The URI's `sslmode` comes first, and
  means what it means to libpq: `require` checks the certificate only where libpq
  finds a root certificate, such as the one in `sslrootcert`, and `verify-ca` checks no
  host name. CrateDB's HTTP client is the exception, as it checks both or neither.
  `ssl=true`, the `verify-ca` and `verify-full` of a `crate://` URI, and the `require`,
  `verify-ca` and `verify-full` of a `cratedb://` URI have it check both. So they ask
  for `SSLmode=verify-full`, with the client's CAs: those in its `ca_cert`, else in
  `REQUESTS_CA_BUNDLE`, else the system's (`sslrootcert=system`, which needs libpq 16
  or later under the driver). `verify_ssl_cert` reaches the client as text, which it
  takes as true. The `allow` and `prefer` of a `crate://` URI ask for
  `SSLmode=require`, as the client then connects over HTTPS only. A URI with
  neither `sslmode` nor `ssl=true` takes `PGSSLMODE` from the environment, or else has
  `SSLmode=prefer`: TLS where the server offers it, or `verify-full` where
  `sslrootcert` is `system`, as in libpq. A mode goes to the driver in lower case,
  and one libpq does not know is refused, since psqlodbc before 18.00.0007 reads a
  mode in another case, and most it does not know, as `disable`.
- libpq's parameters for TLS, GSSAPI encryption and signing in (`sslrootcert`,
  `sslcert`, `sslkey`, `sslcrl`, `channel_binding`, `gssencmode`, `require_auth`,
  `krbsrvname`, `passfile`, ...) reach the libpq under the driver as they reach
  psycopg's, in the driver's `pqopt`:
  `postgresql://u@host/db?sslmode=verify-full&sslrootcert=/ca.pem` gives
  `SSLmode=verify-full;pqopt={sslrootcert='/ca.pem'};`. A parameter that libpq does
  not know fails the connection. psqlodbc 16 passes at most 29 parameters to libpq,
  its own included, and drops further ones without an error.
- A host and port in a PostgreSQL URI's query string (`?host=db&port=6432`,
  `?host=db:6432`, or a socket directory) are where the driver connects. Several
  hosts, in the query string or before the path (`postgresql://u@a,b/db`), need
  `--sql-odbc-uri`.
- `LFConversion=0` keeps the driver on Windows from turning each newline of a text
  value into two characters.
- `arrow_odbc` adds `MaxLongVarcharSize` and `MaxVarcharSize`, at the size limit of
  text (`1048576` by default), so that the driver describes long text at its length.
- A user or database name the driver may read as another, which is one with a `;` or
  with a `{` at its start, is refused.

Two overrides cover everything else:

- `OMNILOAD_ODBC_DRIVER_POSTGRESQL`, `OMNILOAD_ODBC_DRIVER_MSSQL`,
  `OMNILOAD_ODBC_DRIVER_MYSQL`, `OMNILOAD_ODBC_DRIVER_CRATEDB`: the driver's
  registered name or the path to its library, when it is not registered under
  the default name above.
- `--sql-odbc-uri` (or `OMNILOAD_SQL_ODBC_URI`): the whole ODBC connection
  string, for any database with an ODBC driver, a DSN, or a non-default port.
  The source URI is still used for reflection and query compilation. The string is
  used as it is given, without anything the list above adds: write `SSLmode`,
  `LFConversion=0` and, for `arrow_odbc`, the size options into it. psqlodbc's own
  `SSLmode` default is `disable`.

```shell
omniload ingest \
    --source-uri 'crate://crate@localhost:4200/' \
    --source-table 'doc.orders' \
    --dest-uri 'duckdb:///warehouse.duckdb' \
    --dest-table 'shop.orders' \
    --sql-backend adbcbridge \
    --sql-odbc-uri 'Driver={PostgreSQL Unicode};Server=localhost;Port=15432;Database=doc;Uid=crate;SSLmode=prefer;LFConversion=0;'
```

[adbcBridge]: https://github.com/singhpratech/adbcbridge
[arrow-odbc]: https://arrow-odbc.readthedocs.io/
[compatibility matrix]: https://adbcbridge.org/matrix/
