# Changelog

## Unreleased

### Fixed

- **Masking:** Fixed zeros and `false` loading unmasked, from any source, under
  `partial`, `first_letter`, `email`, `phone`, `credit_card`, and `ssn` on a number or
  boolean column. From Arrow data, such as with `--sql-backend pyarrow`, such a column
  often failed the load instead. `stars` loaded them as an empty text. Rows loaded before
  keep these values. To mask them, load them again, for example with `--full-refresh`,
  which drops the existing table. `first_letter` still shows a zero as `0`, since that is
  its first character. Also fixed `round` and `range` calculating with rounded
  numbers above 9007199254740992 or of more than about 15 digits: `round:1` loaded
  `9007199254740993` as `9007199254740992`. `noise` on a decimal now gives a decimal with
  as many decimals as the value, changed by at least one unit of the last one, where it
  failed the load with `--sql-backend sqlalchemy` and loaded as `double` from files. The
  load fails if the result needs more digits than the column has.
- **MongoDB:** Fixed `tls` and `ssl` in a URI connecting without TLS for a value other than
  `true` in lower case, such as `tls=True`, `tls=1`, or `tls=yes`, on sources and
  destinations. Documents were sent unencrypted, and with some login methods the password
  too. If a URI of yours has such a value, consider changing the password. The options now
  accept `true`, `1`, `yes`, `false`, `0`, and `no`, and refuse anything else, including an
  empty value, a repeated option, one with another character next to its name, as in
  `??tls=true`, and one before the `?`, as in `/tls=true`. With `mongodb+srv://`, where
  TLS stayed on, only `false` in lower case turns it off.
  `tlsInsecure`, `tlsAllowInvalidCertificates`, `tlsAllowInvalidHostnames`, and
  `tlsDisableOCSPEndpointCheck` now refuse anything but `true` and `false` in lower case,
  instead of ignoring it.
- **mq-bridge:** Fixed `tls.required` in a URI counting as `false` for a value it did not
  know, such as `tls.required=tru`, and being ignored when empty, which could send the
  password unencrypted. Such a value and a repeated option are now refused. `true`, `1`,
  `yes`, `on`, `false`, `0`, `no`, and `off` go on as before.
- **Notifications:** Fixed a remote notification config including local files with
  Apprise 2.5 and later. Local includes of a remote config are refused again, while its
  own entries and remote includes load.

## 2026/12/26 v0.29.0

### Added

- **BigQuery:** Added support for the goccy BigQuery emulator when
  `BIGQUERY_EMULATOR_HOST` is set, using anonymous credentials and JSONL loader
  files, and added integration tests against the emulator.
- **Development:** Added a Development Containers configuration under
  `.devcontainer/` with the Python toolchain, ODBC drivers, `tursodb`, and
  Docker-in-Docker, plus a workflow that builds and tests it on GitHub Actions.
- **Documentation:** Added LLM-friendly documentation output with
  [sphinx-llm](https://github.com/NVIDIA/sphinx-llm), including Markdown versions
  of pages and `llms.txt` and `llms-full.txt` indexes.
- **Quality:** Added a reduced database matrix for the integration tests, selected
  with `OMNILOAD_TEST_MATRIX=reduced` and used on pull requests. It pairs every
  database with DuckDB only.

### Fixed

- **Core:** Fixed a second load keeping old values at the newest date or time already
  loaded, in Google Ads reports with a merging strategy such as `merge` or
  `delete+insert`, ISOC Pulse, Frankfurter `exchange_rates`, and InfluxDB with
  `--primary-key`. To repair earlier rows, load them again with `--interval-start` and
  `--interval-end`; InfluxDB excludes the end. In plain files in a bucket, with
  `append`, or with `--yield-limit`, changed values can still be left out. The first
  Google Ads load with `append` into a table loaded with a merging strategy adds the
  newest day a second time.
- **SQL:** Fixed large and long numbers loading as other numbers with
  `--sql-backend arrow_odbc`, from columns without a declared precision, such as a
  PostgreSQL `NUMERIC`, and from text loaded as `decimal`. A number that needs more
  digits than its type has now fails the read, naming the column and how to load it
  as text, as with `pyarrow`. A `NUMERIC` with more than 38 declared decimals, loaded
  as `text` or `double`, no longer gets another value.
- **SQL:** Fixed numbers with many decimals loading as other numbers with
  `--sql-backend sqlalchemy` and from `query:` sources, for destinations that load from
  Parquet files. Such a number now fails the read, naming the column and how to load it
  as text, as with `pyarrow`. One whose extra decimals are all zeros loads exactly.
- **DuckDB:** Fixed decimals of more than about 15 digits loading as other numbers from
  a DuckDB or MotherDuck table, such as `0.1` in a `DECIMAL(38, 18)` as
  `0.100000000000000006`. To repair a table loaded incrementally before, run once with
  `--full-refresh`. Without it, incremental loads can add rows a second time, and can
  leave out new rows if the `--incremental-key` is such a column.
- **SQLite:** Fixed integers above 9007199254740992 loading as other numbers from a
  `DECIMAL` or `NUMERIC` column of a SQLite or Turso table, such as
  `1234567890123456789` as `1234567890123456768`, with the `pyarrow` and `sqlalchemy`
  backends. Rows with such a number as their key could replace each other. To correct
  rows loaded before, load them into an empty table, for example with `--full-refresh`,
  which drops the existing one. Without it, incremental loads can add rows a second time,
  and can leave out new rows if the `--incremental-key` is such a column.
- **SQLite:** Fixed SQLite and Turso destinations storing integers above 9007199254740992
  in a decimal column as other numbers, such as `1234567890123456789` as
  `1234567890123456768`, from any source. With `merge` into SQLite, rows with such a
  number as their key could replace each other. Rows loaded before keep their numbers. To
  correct them, load them again into a new table, or into SQLite with `--full-refresh`,
  which drops the existing one. Integers beyond 64 bits are still rounded; load them as
  text.
- **Elasticsearch, Couchbase:** Fixed `secure`, `verify_certs`, and `ssl` in a URI turning
  TLS or its certificate check off for a value they did not know, such as `secure=on` or
  `ssl=tru`, which could send the password unencrypted. They now accept `true`, `1`, `yes`,
  `false`, `0`, and `no`, and refuse anything else, including an empty value, a repeated
  option, and a name in upper case or with spaces, such as `SSL=true`. On an
  Elasticsearch source, `secure=1` and `secure=yes` now use HTTPS, and `verify_certs=1`
  and `verify_certs=yes` check the certificate. For a server without HTTPS, write
  `secure=false`; for one with a self-signed certificate, `verify_certs=false`.

## 2026/12/22 v0.28.0

### Added

- **SQL:** Added `--sql-backend arrow_odbc`, reading SQL sources as Arrow record
  batches through [arrow-odbc](https://github.com/pacman82/arrow-odbc-py) over
  ODBC. Install the `arrow-odbc` extra; see the SQL backends documentation for
  supported databases, types, and options.
- **Quality:** Added gitleaks to `poe lint` using the `nogoo9-gitleaks`
  package.

### Changed

- **CLI:** Rendered `example-uris` output with Rich in terminal colors instead of
  raw markup, corrected the DuckDB and SQLite example URIs, and listed the
  current streaming source schemes.
- **Documentation:** Restructured the handbook with section landing pages, a
  "How omniload works" overview, separate installation and deployment sections,
  and refreshed tutorials, including a credential-free SQLite-to-DuckDB merge
  tutorial. Added JSON and JSONL format pages, OpenGraph preview cards, and
  square Omni Hub logo mark variants as the Sphinx sidebar icon and site favicon,
  removed the duplicate feature list from the landing page, and replaced the
  backlog page with issues.
- **Documentation:** Defined the connector and ecosystem taxonomy, separated
  change data capture from incremental loading with a loading strategies
  overview, documented IPv6 literal hosts in source and destination URIs,
  including brokers and listen addresses, the optional dependency policy for
  platform-limited extras such as `pulsar` and how to combine them with `full`
  (on Linux x86_64, `omniload[full]` needs glibc 2.34, or a compiler and libxml2,
  for `ibm-db`), and PyPI and container installation with Docker and Podman.
- **Jira:** Updated the connector to the rewritten dlt 1.32 verified source.
  `issues` now loads incrementally by `updated` and merges on `id`, Jira fields
  become top-level columns, and new `issue_comments`, `worklogs`, `issue_fields`,
  `workflows`, and `workflow_statuses` tables are available. Removed
  `issue_types`, `statuses`, `priorities`, `resolutions`, `project_versions`,
  `project_components`, and `events`. `--interval-start` and `--interval-end`
  bound the incremental tables and are refused for replace tables. Existing
  tables need one `--full-refresh` run.
- **Kafka:** Made the mq-bridge Kafka source (`kafka+mqb://`) canonical with
  `format=json` and `format=text` payload layouts. Empty and non-JSON messages no
  longer stall consumption, legacy connection options fail with a pointer to the
  mq-bridge mapping table, and `consumer_options` keeps dotted librdkafka setting
  names intact. Binary payloads are unsupported; the native `kafka://` source
  remains for its event layouts and Kafka key and timestamp.
- **OCI:** Included the Apache Pulsar mq-bridge plugin through `omniload[full,pulsar]`
  on both image architectures.
- **Salesforce:** Updated the connector to the rewritten dlt verified source
  using Bulk API 2.0. Tables keep their names, merge on `id` with typed columns,
  and remove records deleted in Salesforce while they remain in its recycle bin;
  `user_role` replaces its table because it has no `IsDeleted` field. `account`
  tracks `SystemModstamp`, custom objects use the new table loader, and
  `--interval-start` and `--interval-end` bound incremental reads. Existing
  tables need one `--full-refresh` run.

### Fixed

- **ClickUp:** Fixed `lists` leaving out every list inside a folder, and `tasks`
  leaving out tasks in those lists. Existing `tasks` loads continue from their
  last `date_updated`; run once with `--interval-start` before your oldest task
  and `--interval-end` in the future to load older tasks from folders.
- **ClickUp:** Fixed a possible endless loop with 100 or more spaces, or 100 or
  more lists outside folders in a space.
- **Core:** Fixed a second load leaving wrong numbers for the newest day of a daily
  report. Anthropic `claude_code_usage`, AppsFlyer `custom:`, and Indeed
  `campaign_stats` kept the old numbers. AppLovin MAX `user_ad_revenue`, AppsFlyer
  `campaigns` and `creatives`, Facebook Ads `facebook_insights`, and Indeed
  `traffic_stats` lost unchanged rows. To repair earlier days, load them again with
  `--interval-start` and `--interval-end`; `claude_code_usage` and `custom:` exclude
  the end day. In plain files in a bucket, changed numbers still do not replace
  loaded ones, and loading an interval again adds its rows a second time. A load
  with `--yield-limit` can leave days incomplete that were complete before.
- **Core:** Handle bracketed IPv6 literal hosts when rebuilding URLs and
  connection strings for InfluxDB, Elasticsearch, DynamoDB, CrateDB, rsync, and
  Databricks OAuth; rsync and IBM MQ over mq-bridge also accept IPv6 literals.
- **Core:** Reject `delete+insert` for destinations without dlt's `delete-insert`
  strategy, including Delta Lake, MongoDB, object storage (`s3://`, `gs://`,
  `az://`, `abfss://`, `adls://`), and `file://` or `csv://`, instead of
  silently falling back or appending. Document the supported Delta Lake
  strategies.
- **Core:** Reject `merge` for object storage (`s3://`, `gs://`, `az://`, `abfss://`,
  `adls://`), where dlt has no merge strategy for plain files. It appended the rows
  and reported success, so a row loaded again was there twice. Use `append` to keep
  that, `replace`, `--full-refresh`, or a Delta Lake destination such as
  `s3+delta://`. Sources that manage their own incrementality still append there.
- **Core:** Reject source-declared merge keys when the destination's selected merge
  strategy would ignore them, such as Delta Lake's `upsert` strategy, bucket
  destinations, or MongoDB. `--full-refresh` drops and reloads the table and is
  allowed where the destination supports dropping tables; MongoDB does not. A merge
  key equal to the primary key, as in Indeed `campaign_stats`, is allowed where a
  load replaces rows by primary key, as in Delta Lake and MongoDB.
- **Facebook Ads:** Honour `--interval-start` and `--interval-end` on `campaigns`
  and `leads` through their dlt incremental, including end-only intervals,
  keeping older rows in newest-first responses and bounding the end date.
  `campaigns` no longer relies on the undocumented `updated_since` parameter, and
  `leads` reads its ads without date bounds so leads of ads changed outside the
  interval are not missed.
- **Fluxx:** Honour `--interval-start`/`--interval-end` by filtering items on
  `updated_at` (falling back to `created_at`) and merging the interval by `id`,
  so a windowed load keeps rows outside the interval instead of replacing the
  table. Full loads without an interval keep replace semantics.
- **Fluxx:** Resolve instance domains with the bundled Public Suffix List instead
  of downloading and caching it, so concurrent processes no longer fail on the
  `tldextract` cache lock.
- **Indeed:** Fixed `campaign_stats` leaving out older days of campaigns, and
  deleting the rows of campaigns that are not part of a load, such as paused ones.
  A day Indeed no longer returns for a campaign now stays in the table.
- **Mailchimp:** Honour `--interval-start` and `--interval-end` on merge
  resources using their incremental cursor, including start-only and end-only
  intervals, and refuse intervals for replace resources that cannot apply them.
  Without an interval, merge resources merge all rows so edits to records with a
  creation or send-time cursor load; `--incremental-strategy replace` is ignored
  and deleted records remain in the destination until `--full-refresh`.
- **Masking:** Fixed the type of masked columns from SQL sources. Masked columns
  kept the source type: `year_only` on a `DATE` loaded 1970-01-01 through
  `sqlalchemy` and failed through `pyarrow`, and text masks such as `hash` or
  `range` on date, number, boolean, or JSON columns failed the same way or loaded
  into a second column such as `birth_date__v_text`. Columns now take the type of
  the mask's result: an integer for `year_only`, text for `month_year`, `hash`,
  and `range`.

  A destination table loaded before this fix keeps its old column type, and
  loading into it fails after emptying the table when the run replaces it. Run
  once with `--full-refresh`. Some destinations cast instead of failing, such as
  DuckDB loading `sequential` tokens as TRUE into a boolean column.

  Loads that succeeded before change type too: a text mask on a binary column is
  now text; a text column with a declared length that a hash or `sequential`
  token can outgrow is now text without the length; `sequential` on a JSON or
  boolean column and `round` on a boolean column are now integers; and
  `month_year` on a date through `sqlalchemy`, which previously loaded the first
  day of the month, now loads `YYYY-MM`; use `--columns "purchase_date:date"` to
  keep the old date. On every source yielding Arrow data, a page whose only
  column is masked and holds only NULL takes the mask's value type, as it
  already did for `hash` and `sequential`: an integer for `round` and
  `year_only`, and text for `month_year`, `range`, and `date_shift` on a column
  without dates. Such a page previously failed beside the pages after it.

- **Masking:** Refused `random` on values without a random replacement, such as a
  time, binary data, or a JSON object. It loaded a time as it was, and binary
  data or a JSON object as the value's own text. The run now fails, as it does
  for an interval. Decimals also loaded unmasked, as text from files, and now
  load as random decimals; Arrow columns of them keep their precision and scale.
- **Monday.com:** Honour `--interval-start` and `--interval-end` on `boards` and
  `updates` through their `updated_at` incremental cursor, including the end
  bound. `updates` reads every page without Monday's creation-date filter, so
  older updates edited since the previous run are not missed. Without an interval, `boards` and `updates` merge
  instead of replacing, so `--incremental-strategy replace` is ignored and
  deleted boards remain in the destination until `--full-refresh`; replace tables
  refuse an interval instead of ignoring it.
- **MongoDB:** An incremental load with a projection expression or a nested
  projection no longer changes the requested fields, except to keep the cursor
  and the primary key. `{"nm": "$name"}` was treated as an exclusion, and
  `{"nested": {"secret": 0}}` was dropped for the cursor `nested.updated_at`.
  Excluding a part of a document key, such as `{"_id.n": 0}`, merged different
  rows into one; the exclusion is now removed with a warning. `_id: 1` beside
  exclusions no longer fails.
- **Snapchat Ads:** Honour `--interval-start` and `--interval-end` through the
  incremental cursor, including end-only and older intervals, and merge interval
  loads of `transactions` by `id` instead of replacing the table. Use
  `last_modified` as the `invoices` incremental key so real API responses no
  longer fail with `IncrementalCursorPathMissing`, cover the whole final day in
  the `transactions` `end_time` parameter, and compare interval bounds with
  millisecond precision so rows at the start of an interval are loaded. Keep
  accounts outside the invoice interval when fetching invoices for all ad
  accounts, and request a single ad account's invoices with its ID rather than
  the ID list in the path. Paginated endpoints no longer send `limit` unless the
  API documents it, while still following the next-page cursor; `members` and
  `roles` refuse an interval instead of ignoring it.
- **SQL:** Fixed large and long numbers loading as other numbers with the default
  `pyarrow` backend, from columns without a declared precision, such as a
  PostgreSQL `NUMERIC` or an Oracle `NUMBER`, and from text loaded as `decimal`.
  A number that needs more digits than the destination type has now fails the
  read, naming the column and how to load it as text.
- **SQL:** Fixed reading from a `postgres://` source URI, which failed with
  `NoSuchModuleError` because SQLAlchemy only knows the `postgresql` name.
- **SQL:** Fixed the ODBC connection string `--sql-backend adbcbridge` derives:
  credentials are quoted as the driver reads them, PostgreSQL hosts, ports, TLS,
  and libpq sign-in options are honoured, and query parameters that would connect
  elsewhere or request TLS or sign-in options the string cannot carry are
  refused. Invalid `cratedb://` `sslmode` values and multiple PostgreSQL hosts
  are refused before
  connecting, and `query:` sources no longer need the adbcBridge package.
- **SQL:** Fixed values that `--sql-backend adbcbridge` loaded wrong from PostgreSQL
  without an error. A date of `infinity` loaded as today's date, a date or timestamp
  before Christ or after the year 9999 as another one, a `numeric` without a declared
  precision with six decimals, and a `bit(5)` as a boolean. They now load as with
  `pyarrow`, or fail the read with the name of the column. Arrays load as JSON. An
  existing table keeps its column types, so run once with `--full-refresh` where it has
  a `numeric` without a declared precision, a `bit(n)`, or an OID.

### Security

- **Security:** Stopped BigQuery, Athena, and Spanner from writing credentials and
  destination settings into `os.environ`, so they no longer leak to later runs,
  other connectors, or child processes. Spanner supplies credentials on each
  SQLAlchemy connection without leaving a temporary credentials file behind, and
  BigQuery no longer assigns `None` to `os.environ` when building its staging
  destination.

## 2026/12/18 v0.27.0

### Changed

- **Documentation:** Reworked the connector index pages with icon grids, categorized
  sections, and direct links to each integration.
- **Elasticsearch:** Honour write dispositions. `replace` deletes the index once
  per load package; `append` no longer clears it. A file-family load without
  `--incremental-strategy` appends instead of replacing the index, so add
  `--incremental-strategy replace` to scheduled CSV loads that should reset it.
  Merge, delete+insert and `--full-refresh` are refused until the sink can
  implement them.
- **MongoDB:** Use the documented `database.collection` form for `--dest-table`
  and require it explicitly. Previously the whole name was treated as a
  collection in the URI database, so `mydb.users` wrote to
  `omniload_db.mydb_users`. Jobs that already name a database now target that
  database; omitting `--dest-table` is refused because the defaulted source name
  could overwrite the source collection on the same server. An incremental job
  that keeps its `--pipelines-dir` loads only new rows into the newly targeted
  collection after the upgrade; run once with `--full-refresh` to load the older
  rows into it too.
- **Oracle:** Allow installing `oracledb` 26.x, so Python 3.15 no longer builds it
  from source. The old `<5` bound excluded every calendar-versioned release
  after 4.x. The cx_Oracle compatibility shim now handles the `version`
  attribute as a string instead of treating it as a module.

### Fixed

- **ClickUp:** `--interval-end` now bounds the `tasks` resource; previously the end
  date was accepted but ignored.
- **Core:** On Windows, report a load's own error when dlt still holds a staged file
  open and the temporary pipelines directory cannot be deleted. `run_ingest()`
  used to raise the cleanup `PermissionError` (`NotADirectoryError` on Python
  3.10) instead. Cleanup now logs a warning naming the directory.
- **DynamoDB:** Use a composite primary key of the hash and range key, not the
  hash key alone, for a table with a sort key, so the load no longer merges
  rows that share a hash key. dlt's row identity hash changes with the key, so
  the first incremental append after upgrading can load the rows at the stored
  cursor value once more for such a table.
- **Google Sheets:** Keep data types with their columns when a non-date format
  precedes a date format; previously the following columns inherited the
  previous column's type. A table loaded before this fix keeps its old column
  types, so run once with `--full-refresh` to recreate it.

## 2026/12/11 v0.26.0

### Fixed

- **Core:** Reject `--incremental-strategy scd2` for every non-SQL source, as for
  `cdc`, and for destinations without an SCD2 strategy for the table: MongoDB,
  Elasticsearch, file and bucket destinations, and Delta Lake. Sources that
  manage their own incrementality without a run-level write disposition, such as
  Kinesis, used to drop `scd2` and load with their own strategy; sources with
  their own cursor, such as Kafka or Asana, retired every record a later run did
  not read. Destinations without an SCD2 strategy kept no history: `file://`
  wrote rows without validity columns. These loads now fail before loading
  anything, including under `--dry-run`.

### Security

- **Security:** Replace `orjson` with `meteorjson` to address CVE-2026-111182,
  CVE-2026-111186, CVE-2026-111189, and CVE-2026-120506.

## 2026/11/20 v0.25.0

### Fixed

- **Core:** Load `timedelta` values and Arrow `duration` columns as interval text
  instead of failing the run. dlt has no interval type, so values reach it in
  PostgreSQL's interval format, such as `1 day 02:03:04.5`, which PostgreSQL and
  DuckDB cast back to `INTERVAL` within their interval range. This covers
  PostgreSQL `interval`, Exasol `INTERVAL DAY TO SECOND`, and DuckDB `INTERVAL`
  through the `sqlalchemy` and `pyarrow` SQL backends, and duration columns,
  dictionary-encoded ones included, in files read through `file://` and other
  filesystem sources.

  Drivers fold months into days before handing over a `timedelta`: psycopg2
  counts a year as 365 days and a month as 30; DuckDB counts a year as 360 and a
  month as 30. `1 year 2 months 3 days` therefore loads as `428 days` from
  PostgreSQL and `423 days` from DuckDB. Arrow `month_day_nano_interval`
  columns, such as DuckDB's Arrow export, still fail the load, and durations
  inside list or struct columns are not converted.
- **Masking:** Apply `--mask` to sources that yield Arrow record batches, such as
  `--sql-backend adbcbridge` and Parquet files read with `#use_pyarrow=true`.
  Their columns were loaded unmasked. On Arrow items, only masked columns are
  rebuilt; other columns keep their types and metadata, where a nullable integer
  column used to come back as floating point. Masks read each column's own
  Python values, as on dict rows, so some masked Arrow values change:
  - A NULL in an integer, floating-point, string, or timestamp column reaches
    the mask as `None`, where it was `nan`, `<NA>`, or `NaT`. Hashes of NULL are
    NULL; `sequential` and `uuid` give no token (where `uuid` gave every NULL
    one shared token); `stars` gives an empty string; `partial` and
    `first_letter` give NULL.
  - An integer in a plain Arrow integer column, or in an integer field of a
    struct column, that holds a NULL was hashed as a float (`1.0`) and is hashed
    as the integer.
  - A list value, or a struct holding one, is hashed with Python's list text
    (`[1, 2]`), where it was NumPy's (`[1 2]`, or `array([1, 2])` inside a
    struct).
  - An interval or duration value is hashed as Python's `timedelta` text
    (`1:00:00`), as through the `sqlalchemy` SQL backend, where the `pyarrow`
    backend hashed pandas' (`0 days 01:00:00`). A nanosecond duration column
    still reaches the mask as a pandas `Timedelta` and is hashed from its text.
  - A column that `pandas` metadata names as the index was skipped and is
    masked now.
- **Masking:** Give masked Arrow columns one type per column across batches. A
  masked column whose mask returns values unchanged, such as `round` on a
  timestamp, loads exactly as unmasked, apart from integer, floating-point, and
  text columns (including dictionary-encoded ones). What a mask returns from
  those takes one type whatever values a batch holds, as long as it returns one
  kind: integers as `int64` (`uint64` from a `uint64` column), floating-point
  as `double`, and text as `string`. An `int32` column that `year_only` leaves
  alone therefore loads as `int64`.
- **Masking:** Handle all-NULL masked Arrow columns. A masked column whose values
  all load as NULL, including NaN, takes the type its mask gave the same column
  and source type in an earlier batch of the same resource, or Arrow's `null`
  type before one exists, so it loads beside surrounding batches. If that would
  leave a batch with no column of another type, which dlt loads as no rows,
  masked columns take the type their mask gives any value: text from `hash`,
  `sha256`, `md5`, `hmac`, and `uuid`, and `int64` from `sequential` (`uint64`
  from a `uint64` column). Other masks use their source type (`int64`, `uint64`,
  `double`, `string`, or the source type for other kinds). Later all-NULL
  batches take the same type. Rows load, and a later batch that the mask types
  differently, such as `partial` on an integer column whose first batch is all
  NULL, fails the run instead of losing rows.
- **Masking:** Hash masked `timedelta` values and Arrow `duration` columns from
  their `timedelta` value before it becomes text. Driver subclasses such as
  pyexasol's read as plain `timedelta`, so intervals hash alike through either
  SQL backend. Only value masks apply: `hash`, `sha256`, `md5`, `hmac`,
  `redact`, `stars`, `fixed`, `uuid`, and `sequential`. Any other mask on such a
  column fails the run. `round`, `range`, and `noise` return the interval
  unchanged; date masks read its text as a time of day, and `random` returns its
  text, so none of them masks it. `partial`, `email`, `phone`, `credit_card`,
  `ssn`, and `first_letter` read a value's text: they used to load pieces of a
  nonzero interval's text and return a zero interval unchanged, and now fail the
  run. `month_day_nano_interval` columns are not checked: `random` loads their
  text unmasked, and text masks load pieces of it.
- **Masking:** Reject a mask that returns different kinds of values in one Arrow
  column. This includes dates or times beside other values, such as `date_shift`
  on an integer column where only some values parse as dates, and text beside
  numbers, such as `year_only` on text where only some values parse or `partial`
  on an integer column, which returns zero unchanged. The same holds across
  batches, including numbers of two kinds: `year_only` on a floating-point
  column returns years for parsed dates and leaves other values unchanged, so
  one batch can load as `int64` and another as `double`, which cannot load
  together.
- **SQL:** Bind `:interval_start` on a resumed incremental `query:` table to the
  cursor value the previous run stored. The query now reads rows from that
  cursor onward instead of binding `--interval-start` (or `0001-01-01` without
  one) and reading the whole result on every run. As on a table, the stored
  cursor outranks `--interval-start` unless `--interval-end` is also given, and
  a query that selects `:interval_start` as a column loads the stored cursor
  there.

  A query that compares with `>` now misses rows added at the stored cursor
  value after the previous run; compare with `>=`. A query that compares
  `:interval_start` with a column other than the incremental key, such as a date
  column with an integer key, now drops rows or fails when the run binds the
  stored cursor; write such a fixed bound into the query as a literal.
- **SQL:** Resume incremental `query:` tables from DECIMAL, floating-point, text,
  and TIME cursor columns. The second run failed with a `KeyError` naming
  `decimal.Decimal`, `float`, `str`, or `datetime.time`. A stored cursor of
  another type, such as BOOLEAN, now fails with an error naming the column and
  type.

## 2026/11/17 v0.24.0

### Added

- **Deployment:** Add an AWS Lambda recipe in `examples/aws-lambda`: a container
  image and CloudFormation template run one job per invocation, with a smoke
  test on the `Floci` emulator and a CI workflow that builds the image and runs
  it. Documented under {ref}`Managed runtimes <managed-runtimes>`.

### Changed

- **Delta Lake:** Use the AWS default credential chain for `s3+delta://`
  destination URIs without keys, and validate URI options more strictly.
  - Accept an S3 URI naming only a non-empty `endpoint_url` and/or `region`,
    using the default credential chain. It was refused as missing
    `access_key_id`.
  - Refuse a query naming only blank options on `s3+delta://`, `gs+delta://`,
    and `az+delta://` URIs, such as `?endpoint_url=` or `?credentials_path=`,
    which used to read as no query. Also refuse `layout`, which was ignored, on
    an S3 URI with both keys, on a `gs+delta://` or `az+delta://` URI with
    credentials, and on `file`, `hdfs`, and `lakefs` URIs.
  - Name the offending option instead of the missing `access_key_id` for an
    unknown option or `layout=x` on a keyless S3 URI, and for `layout=x` on a
    `gs+delta://` or `az+delta://` URI without usable credentials. Also name an
    invalid `endpoint_url`, or a blank `endpoint_url` beside a non-empty
    `region` (or a blank `region` beside a non-empty `endpoint_url`), on a
    keyless S3 URI.

## 2026/11/04 v0.23.0

### Added

- **Exasol:** Add a source for `exa://` and `exa+websocket://` URIs through the
  sqlalchemy-exasol websocket dialect. Install with the new `exasol` extra (part
  of `full`; empty on Python 3.15, which the dialect does not support yet).
  Sessions run in UTC, so `TIMESTAMP WITH LOCAL TIME ZONE` values load as the
  correct instants, and aware `--interval-start`/`--interval-end` values are
  converted to UTC before binding. The `adbcbridge` and `connectorx` backends,
  which read over their own connection, are refused for Exasol. pyexasol's
  usage telemetry is disabled, like dlt's.
- **Filesystem:** Add the `oci` extra for `oci://` sources, included in `full`. Once
  [dlt-filesystem] moves `ocifs` out of its base install, reading from OCI needs
  `omniload[oci]` or `omniload[full]`.

### Fixed

- **Filesystem:** Require [dlt-filesystem] 0.27. It stops readers from resolving
  their arguments from dlt config, so an exported `COLUMNS`, as on
  readline-enabled Pythons, no longer reaches the Feather, ORC, and Avro readers
  as a column selection. An `s3://` URI that names no key, for a source,
  destination, or remote SQLite or DuckDB file, uses the AWS default credential
  chain.

## 2026/10/30 v0.22.0

### Changed

- **Dependencies:** Update to dlt 1.32.

## 2026/10/25 v0.21.1

### Fixed

- **CLI:** Validate `--loader-file-format` against the resolved destination, so
  MongoDB accepts `parquet` and refuses `jsonl` without an `AttributeError`.
  Destination capability errors list the CLI's loader-format and
  incremental-strategy values. Correct the ClickHouse note: integration tests
  cover `delete+insert` and `merge`; `cdc` and `upsert` are unsupported, and
  `scd2` is untested.
- **SQL:** A `query:` source restores dlt's table loader after resource
  construction, including when construction fails, so a later plain-table load
  in the same interpreter uses its normal loader. Concurrent SQL resource
  construction still shares the temporary module-level replacement.

## 2026/10/23 v0.21.0

### Added

- **Incremental:** Add the `upsert` and `cdc` strategies. `upsert` inserts and
  updates by primary key without deleting. `cdc` keeps the destination equal to
  the source, deleting rows the source no longer holds; it is accepted for SQL
  database sources only and, like `scd2`, rejects options that read part of a
  table. Both need a primary key from the table or `--primary-key`. dlt 1.31 is
  the new minimum version.

  `scd2` now also rejects `--interval-start`/`--interval-end` on a `query:`
  table that binds them, which windowed the read the same way. A plain `merge`
  or `delete+insert` now names the destination's default merge strategy, so a
  strategy an earlier load stored on the table, such as `cdc`, no longer carries
  over. A table loaded with `scd2` and then with a plain `merge` uses the
  destination's default and keeps no history for the keys that load reads.
  `upsert` and `cdc` are rejected up front on destinations that have no such
  strategy for the table. See {ref}`Incremental loading <incremental-loading>`.

### Changed

- **Connectors:** Verify support for DuckDB 2.x.

### Fixed

- **Filesystem:** An ORC export that PyArrow refuses, such as a time column under
  `--loader-file-format parquet`, no longer leaves a zero-byte file at the
  destination path or truncates an existing file. [dlt-filesystem] 0.22 is the
  new minimum version.

## 2026/10/21 v0.20.0

### Added

- **Notifications:** Send one short report per run to any Apprise target through
  `--notify <apprise-url>` and `--notify-config <path-or-url>`, both repeatable.
  Inline URLs receive every report; config entries route by tags (`success`,
  `failure`, `always`); `--notify-on failure` keeps a job quiet while it works.
  Every target is checked before the load starts, and a report that cannot be
  sent afterwards only logs a warning. Reports name schemes, stages, and
  exception types, never URIs, query text, or error messages. Install
  `omniload[notify]`; `run_ingest` accepts `notify`, `notify_config`, and
  `notify_on`. See {ref}`Notifications <notifications>`.
- **Turso:** Add a source and destination for local files and Turso Cloud.
  `turso:///path/to/app.db` is an in-process file; `turso://host?authToken=...`
  is a remote database, either Turso Cloud or a self-hosted
  `tursodb --sync-server` (`tls=false` for plain HTTP). Both use pyturso's
  SQLAlchemy dialects (`pip install 'omniload[turso]'`, not available on
  Windows).

  A remote database is read and written through a replica bootstrapped for the
  run and discarded afterward. A destination run pushes the replica once the
  load commits and cannot be combined with `--pipelines-dir`. The destination
  writes to the `main` schema with `append` and `replace` only: a merge load
  into Turso deletes rows it should keep (tursodatabase/turso#6279), so `merge`,
  `delete+insert`, `scd2`, and a source's own merge resources are refused before
  writing, as is `--full-refresh`.

### Changed

- **Core:** Keep datetime normalization compatible with dlt 1.31 while retaining
  support for older dlt releases.
- **Filesystem:** Extract fragments of code into the dedicated [dlt-filesystem]
  package.

## 2026/09/27 v0.19.0

### Added

- **Filesystem:** Write XLSX files through the local `file://` destination. Each
  workbook has one worksheet named after the destination table, so a later load
  finds the table by name. Refuse a value an Excel cell would store differently,
  naming the column: an integer beyond 2^53, NaN or infinity, a string past
  32,767 characters, or a date before March 1900. Document Excel's own limits
  rather than refusing them: floats keep 16 significant digits and times read
  back to the millisecond. Nested values, binary, and decimals are written as
  text, as CSV writes them.

### Fixed

- **Filesystem:** Declare the dependencies [dlt-filesystem] imports. A standalone
  `pip install dlt-filesystem` lacked Polars, so reading a CSV failed with
  `No module named 'polars'`; Polars is now a base dependency. BSON, the DuckDB
  CSV reader, and spreadsheet formats (XLSX, ODS) move to the `bson`, `duckdb`,
  and `spreadsheet` extras. Without an extra, its formats are left out of the
  supported-formats message and the reader names the extra to install.
  `omniload` installs are unchanged because omniload already carries all of
  these.

## 2026/09/23 v0.18.0

### Added

- **Filesystem:** Read and write Vortex files. `.vortex` and `.vortex.gz` files read
  on every filesystem source, and the local `file://` destination writes them.
  A remote or gzipped file is staged to a local temporary file first because
  the Vortex library opens files by path only. Enable through the new `vortex`
  extra, which requires Python 3.11 or newer and is included in `full`.

### Changed

- **Filesystem:** Ship the filesystem and blob stack as its own distribution,
  [dlt-filesystem], under `packages/dlt-filesystem/` with its own dependencies.
  A dlt user can install the readers, the strict lister, and the Arrow
  `readinto` shim without omniload's dependency list: 136 distributions instead
  of 250. Existing install lines resolve to the same packages: `omniload`,
  `omniload[filesystem]`, `omniload[iterable]`, and `omniload[full]` forward to
  the new distribution. Install hints for a missing long-tail decoder name
  `dlt-filesystem[iterable]`, the extra that supplies it.

## 2026/09/17 v0.17.0

### Added

- **SQL:** Add an `adbcbridge` backend that reads through the database's ODBC
  driver via [adbcBridge](https://github.com/singhpratech/adbcbridge) and yields
  Arrow record batches directly, without Python rows in between. SQLAlchemy
  still reflects tables and compiles queries, so `--incremental-key`,
  `--sql-limit`, `--sql-exclude-columns`, `append`, and `merge` work as with
  other backends. `--sql-backend adbcbridge` derives the ODBC connection string
  from the source URI for PostgreSQL, Microsoft SQL Server, CrateDB (over its
  PostgreSQL wire protocol), and MySQL. Use `--sql-odbc-uri` for other
  databases and `OMNILOAD_ODBC_DRIVER_<FAMILY>` to rename a driver. Column types
  arrive at the precision the column declares, such as a PostgreSQL
  `TIMESTAMP(0)` as seconds. Install the `adbcbridge` extra (adbcBridge 0.1.3 or
  later, part of `full`). Thanks, @singhpratech.

### Fixed

- **Filesystem:** Declare the run options each `dlt_source` implementation consumes.
  `filesystem_incremental` and `column_types` are now named parameters on every
  reader instead of being read from `**kwargs`, so other omniload run options
  such as `page_size` pass through to the fsspec/Arrow constructor instead of
  being silently dropped. Most backends ignore unknown keywords; at least WebDAV
  raises. A row-level `--incremental-key` now raises for every scheme in the
  family; some silently accepted it before because the guard depended on a value
  the caller had already cleared.
- **Filesystem:** Read the whole body when an HTTP block size is `0`. fsspec's
  streaming file reports `seekable()` as `True` and then raises on the first
  seek, so `block_size=0` broke readers that seek: Parquet, ORC, Feather, JSONL,
  and a headerless CSV without column names. CSV, JSON, BSON, MessagePack, CBOR,
  and Avro kept working, making the failure look format-specific. The fix
  applies to the effective block size, covering both the `block_size` argument
  and `FSSPEC_HTTP_BLOCK_SIZE=0` from the environment, so `omniload ingest` is
  covered as well as sources built in Python.
- **Filesystem:** Stop the Parquet writer emitting integer columns its own reader
  cannot open. Polars widens integers past the signed 64-bit range to 128 bits,
  which Parquet has no type for; the writer emitted an untyped 16-byte
  `FIXED_LEN_BYTE_ARRAY` that `pyarrow` refuses to read and DuckDB returns as a
  `BLOB`. Narrow columns whose values all fit `0..2**64-1` to `uint64`,
  including inside structs and lists of structs, so they read back unchanged.
  Values above `2**63` remain unsupported by the alternative `write_orc` and
  `write_feather` writers, which refuse from there up. Past `2**64-1`, or with
  any negative value in a column that another row widened, all three refuse; the
  Parquet writer names the offending value before opening the file.

## 2026/09/10 v0.16.0

### Added

- **Filesystem:** Accept every keyword that dlt's own `filesystem()` and `readers()`
  accept. Calls written against `dlt.sources.filesystem` that pass `kwargs`,
  `client_kwargs`, or `incremental` now work against
  `dlt_filesystem.source.adapter`. `kwargs` and `client_kwargs` reach the fsspec
  constructor and its native client. An `incremental` cursor with `row_order`
  orders the listing by its cursor field, matching dlt for both
  `last_value_func` directions. The parameters are keyword-only and appended, so
  existing positional calls keep their meaning. Because dlt's positional slots
  for `kwargs` and `client_kwargs` sit where `require_file_match` and
  `filesystem_incremental` are, compatibility is keyword-only.

  `extract_content` now declares its default as `False`, matching its actual
  behaviour and dlt's declaration; pass `extract_content=True` for file content
  in the listing. Declaring `incremental` makes dlt attach its
  `IncrementalResourceWrapper`, as on dlt's own filesystem resource: read the
  cursor from `resource.incremental.incremental`, and treat a resource with no
  cursor as `resource.incremental.incremental` being `None` rather than
  `resource.incremental`. Bound clones of one resource share a cursor, like
  dlt's today, though this is not a guarantee; build separate resources for
  independent cursors.
- **Filesystem:** Read Apache Avro on every filesystem source.
  `file://events/day.avro` loads, as do `s3://bucket/events/day.data#avro` and
  other sources using the shared readers. Avro is decoded with Polars, already
  a core dependency, so nothing new is installed. Logical types return as
  themselves: `date` as a date, `timestamp-micros` and `timestamp-millis` as
  UTC-aware datetimes, `time-micros` as a time, and `decimal` as a decimal.
  `#columns=` and `#chunksize=` work as on other columnar readers. Avro is
  read-only: the available Avro writer corrupts a list column holding an empty
  list before a non-empty one, so registering it would offer an export that
  fails silently on ordinary data. Three Avro schemas have no mapping and are
  rejected by name rather than loaded in part: a `map` field, a field typed
  `null` outright, and a union with more than two branches.
- **Filesystem:** Read Feather V2 on every filesystem source.
  `file://events/day.feather` (or `.arrow`, `.ipc`, or a `#feather` hint on any
  name) loads Apache Arrow IPC data through PyArrow one record batch at a time,
  so batched files are never fully materialized. `#columns=` and `#chunksize=`
  work as for ORC. Feather V1 is a different container and is refused by name
  rather than reported as a damaged file.
- **Filesystem:** Write Feather V2 from `file://`. `file://export/users.feather` (or
  `.arrow`, `.ipc`, or a `#feather` hint) writes one Arrow IPC file.
  Timezone-aware timestamps, times, decimals, nested lists and structs, and
  all-null columns reach the file as themselves when handed to the writer. What
  a load delivers depends on dlt's staging rather than the writer, and the
  filesystem page documents it: default staging writes temporal, decimal, and
  binary columns as text; Parquet staging writes nested values as JSON text; a
  wholly null column is dropped either way; and a duration column fails at
  extract. This applies to `file://` generally, not only Feather.

### Changed

- **Filesystem:** Write CSV and Parquet from `file://` through Polars. Both writers
  used to build their column union by hand because dlt omits a null key rather
  than writing it; Polars now builds that union from every row. The change
  affects how values are spelled, not which rows are written.

  A boolean writes as `true`/`false` in CSV instead of `True`/`False`, matching
  the JSON and YAML writers. Nested documents write as JSON (`{"a": 1}`) instead
  of an unparseable Python repr (`{'a': 1}`), and binary writes as base64
  instead of `b'hi'`, matching the JSON writers. Under
  `--loader-file-format parquet`, the one path that hands writers native values,
  a time column keeps nanosecond rather than microsecond precision, a datetime
  writes ISO 8601 with a `T` separator, and a Parquet decimal column uses the
  format's maximum precision instead of the source's while preserving values
  and scale. Some floats keep their value but change spelling in CSV: `1e-05`
  writes as `0.00001`, `1e-07` as `1e-7`, and NaN as `NaN`.

  CRLF line endings and Snappy Parquet compression are unchanged. Parquet column
  types are unchanged apart from the time and decimal changes above: a reader
  that reports Arrow types shows `large_string` where it showed `string`, which
  is the Arrow schema travelling alongside rather than the file's own, while the
  decimal annotation moves to the format's maximum precision and a wider
  fixed-length store. One case stops working: a Parquet export of a decimal
  column wider than 38 digits of precision, which PyArrow held in a 256-bit
  decimal and Polars cannot hold at all. The same column still exports to CSV,
  JSON, JSONL, and YAML digit for digit.

### Fixed

- **Filesystem:** Name formats rather than extensions in the supported-format
  message. A reader registered under several extensions listed all of them, so
  `.arrow` and `.ipc` would have read as separate formats alongside Feather. The
  message now advertises only the canonical name, matching what the write side
  already did for `.yml`.

## 2026/09/07 v0.15.0

### Added

- **Filesystem:** Add an Apache ORC reader and local ORC output through `file://`.
  The writer uses PyArrow and preserves columns first encountered in later rows.
- **Filesystem:** Write JSON from `file://` and register writers instead of
  hand-wiring them. `file://export/users.json` (or a `#json` hint) writes one
  JSON array document, the shape the `.json` reader expects. Registering a
  writer is now one record in `dlt_filesystem.target.registry`, like readers:
  the supported-format tuple, error message, and end-to-end test matrix derive
  from it, and a test fails when the documentation names a different set. Two
  writers claiming one format now raises an error instead of letting the last
  one win.
- **Filesystem:** Write YAML from `file://`. `file://export/users.yaml` (or `.yml`,
  or a `#yaml` hint) writes one document holding a sequence of mappings, the
  shape the `.yaml` reader expands into a table. Keys keep the column order from
  the load, non-ASCII text is written as itself rather than escaped, and a load
  with no rows writes an empty sequence. Writing YAML needs PyYAML from the
  `omniload[iterable]` extra, which reading YAML already needs.

### Changed

- **CSV:** Share the `file://` implementation in `csv://`. It remains a CSV-only
  scheme and every existing command still resolves, but behaviour changes. On
  read:
  - Values are typed rather than all strings: numbers and booleans are
    inferred; ISO date strings stay strings.
  - A row whose fields are all empty is kept as a row of nulls instead of being
    dropped.
  - An empty field loads as null when unquoted and as an empty string when
    quoted; the old reader dropped every empty field, so both produced null.
  - The path grammar gains globs, gzip, split form, Windows drive and UNC paths,
    and `#csv_headless` / `#csv_duckdb` hints.

  A rerun with no `--incremental-strategy` now appends rather than replacing;
  pass `--incremental-strategy replace` for the previous behaviour. A
  destination that implements no append disposition now requires `replace`
  rather than merely recommending it (MongoDB is one and rejects the load
  without it). `merge`, `delete+insert`, and `scd2` are rejected because the
  shared reader exposes no incremental or merge key, and `--incremental-key` is
  rejected for the same reason: the row cursor compared raw strings against
  parsed datetimes and crashed when given an interval, so it is removed rather
  than ported. File-level selection by modification time is available through
  `--filesystem-incremental`. A non-CSV selection (`csv://data.jsonl`,
  `csv://feed.dat#parquet`, `csv://book.xlsx`) is rejected before any file is
  read; use `file://` for those.

  On write, a load that dlt split across several files wrote only the first and
  still exited zero, silently dropping rows; every row now reaches the output
  file in a deterministic but not necessarily source order. A destination path
  naming a different known format (`csv://out.jsonl`, `#parquet`) is rejected,
  while an extensionless or unrecognised-extension path (`csv://report`,
  `csv://out.dat`) still writes CSV.
- **Dependencies:** Verify compatibility with Polars 2.

### Fixed

- **Filesystem:** Read back every intermediate format dlt stages in `file://`.
  Staged files were typed by running `file(1)` and matching its English output,
  which is absent on Windows, varies by version, and cannot distinguish gzipped
  CSV from gzipped JSONL because dlt compresses both. `--loader-file-format csv`
  failed with a JSON decode error, and an uncompressed JSONL intermediate loaded
  or was refused as unknown depending on row count, because `file` names a
  one-line file differently from a many-line one. Both work now: the format
  comes from the name dlt gave the file, CSV is read with the delimiter,
  encoding, and line terminator dlt used, and the staging directory names its
  own files rather than inheriting a `layout` or `extra_placeholders` meant for
  real destinations. A format with no row-shaped reader, such as
  `insert_values`, is named in the error instead of being misread as JSON. A
  destination table in dlt's reserved `_dlt_` namespace is refused rather than
  exported with dlt bookkeeping mixed into rows.
- **Filesystem:** Write files as UTF-8 regardless of process locale. Readers decode
  as UTF-8 unconditionally, so a CSV or JSONL export with non-ASCII text
  previously failed to write, or wrote bytes it could not read back, under a
  non-UTF-8 locale.

## 2026/09/01 v0.14.0

### Added

- **Connectors:** Add source and target adapters for the Delta Lake table format.
- **Core:** Add `--reshape <engine>:<spec>` to restructure each source document
  before loading. It flattens nested objects into columns, coerces types, and
  leaves arrays as real lists rather than opaque JSON. Three engines:
  `python:<module>:<callable>` (per row, preserves `Decimal`), `jq:<program>`
  (per row, through Tikray), and `polars:<recipes>` (per Arrow batch, compiled
  through macropipe). The jq and Polars engines need the new `omniload[reshape]`
  extra; Polars also needs an Arrow-yielding source, which today means MongoDB
  only. While a reshape is active, the MongoDB source stops JSON-hinting
  top-level arrays so they land as child tables rather than JSON columns.
  Filesystem readers set `max_table_nesting = 0`, so a list produced by a
  reshape there stays a JSON column.

### Fixed

- **Filesystem:** Give the Arrow-backed filesystems (`file://`, `s3://`, `r2://`,
  `az://`, `hdfs://`, `rsync://`) read handles that implement `readinto`.
  fsspec's `ArrowFile` mirrors a fixed method list from the underlying pyarrow
  stream and omits `readinto`, so any reader filling a caller-supplied buffer
  fails. Gzip exposes this: fsspec registers isal's `IGzipFile` as its `gzip`
  codec when `isal` imports, and stdlib `GzipFile` otherwise, and isal
  decompresses through `readinto`. A `.gz` file read through any of those
  schemes raised `AttributeError: 'ArrowFile' object has no attribute
  'readinto'` in environments that merely had isal installed, and read fine
  elsewhere. omniload does not depend on isal, but anything pulling in `xopen`
  brings it on x86-64 and AArch64.
- **MongoDB:** Build a `PyMongoArrowContext` per wire batch in the Arrow loaders
  instead of once per cursor. `finish()` leaves accumulated builders in place,
  so the shared context replayed each earlier batch as a row of nulls: a
  collection spanning two batches emitted phantom all-null rows, on any primary
  key. This became reachable when `data_item_format` became settable per run.

## 2026/08/27 v0.13.0

### Added

- **Filesystem:** Build reader transformers from registration records instead of a
  second hand-written adapter list, and expose the DuckDB CSV reader through
  `#csv_duckdb` and `.csv_duckdb`.
- **mq-bridge:** Require mq-bridge-py 0.4.7 (was 0.3.2) and add three transports:
  Redis Streams (`redis-streams+mqb://`), Apache Pulsar (`pulsar+mqb://`), and
  WebSocket (`websocket+mqb://`). Pulsar ships as a separate native plugin
  outside mq-bridge, installed through the new `omniload[pulsar]` extra and
  registered on demand. It stays out of the base install and `omniload[full]`
  because its wheels require glibc >= 2.34 on x86_64, glibc >= 2.38 on aarch64,
  and omit Windows arm64, all narrower than omniload's platform floor. mq-bridge
  names its Redis endpoint `redis_streams`, but URI schemes cannot contain
  underscores, so omniload uses `redis-streams+mqb://`. A WebSocket source is a
  server: mq-bridge binds the authority and ingests frames clients push to it,
  so `--source-table` names the HTTP path served and
  `max_messages`/`idle_timeout_ms` bound the run instead of end-of-stream.
  Thanks, @marcomq.

### Fixed

- **mq-bridge:** Nack batches left outstanding at the end of a run instead of only
  closing the consumer, so the broker redelivers them immediately rather than
  after a visibility timeout. This covers a failed load and a `--yield-limit`
  that truncated a batch mid-yield. On transports without per-message nack, such
  as Kafka, this still only leaves the offset unadvanced, so redelivery waits
  for the next run or rebalance as before. Delivery remains at-least-once,
  deduplicated on `_mqb_id`.

## 2026/08/24 v0.12.0

### Added

- **HTTP:** Resolve `*`, `?`, and recursive `**` wildcards against links exposed by
  an HTML directory index. The server's index remains the boundary of what the
  source can discover.
- **HTTP:** Support `--filesystem-incremental` when every selected file returns a
  valid `Last-Modified` header. A glob over an HTML directory index gets the
  timestamp with one metadata request per matched file. A concrete file reuses
  the header returned during discovery. A missing or malformed header stops
  extraction and names the query-free file URL instead of letting dlt synthesize
  the current time and reload every run.
- **Table names:** Route three-component names to the destination catalog:
  `project_id` on BigQuery, `catalog` on Databricks, the database on MotherDuck,
  and `aws_data_catalog` on Athena, which had no other way to reach a
  non-default catalog. For Postgres, Snowflake, Redshift, MSSQL, Synapse, and
  Trino, the catalog is the database the connection opens, so the first
  component selects it: `--dest-table reporting.public.orders` connects to
  `reporting` regardless of the URI path. This is deliberate; the URI stays the
  way to pin one database for a run. DuckDB and CrateDB keep two-level names
  because neither can address a second database on one connection. Thanks,
  @hampsterx.

### Changed

- **Table names:** Three behaviour changes follow. A dotted MySQL or SQLite
  destination name is now routed rather than flattened: `--dest-table foo.bar`
  on MySQL writes table `bar` in database `foo`, where it previously created
  one table named from the literal `foo.bar`; SQLite's `main.widgets` no longer
  becomes a table called `main.widgets` in `main`. Both wrote to the wrong
  place before, so pipelines relying on the old spelling load somewhere new. A
  three-part SQL source name is now refused rather than misparsed: it used to be
  cut at the first dot, so `public.order.items` silently became schema `public`
  and table `order.items`. SQL sources are two-level, so the error names the
  accepted format and points to `--source-uri` for the catalog. Spell a table
  whose name contains a dot as `public."order.items"`. Thanks, @hampsterx.
- **Table names:** Use one quote-aware parser for `catalog.schema.table` across
  every source and destination, replacing six ad-hoc conventions that each
  handled the same spelling differently. Names are right-aligned, so shorter
  names keep their shape: `table` and `schema.table` stay as before, except for
  the MySQL and SQLite routing changes below. Quote individual components with
  `"`, `` ` ``, or `[]` to write a name containing a dot. A whole path wrapped
  in one pair of backticks is refused by name because each component quotes
  separately. Each platform declares the shape it accepts, so an unrepresentable
  name is rejected with a message naming what the platform takes and where to
  put the catalog, rather than being silently truncated or flattened. Thanks,
  @hampsterx.

## 2026/08/21 v0.11.0

### Changed

- **Azure:** Read `az://`, `adls://`, and `abfss://` through `pyarrow.fs` instead of
  adlfs to cut per-file open cost for glob loads. Measured against Azurite:
  opening and reading 300 small blobs costs 2.4 ms/blob through Arrow against
  6.7 ms/blob through adlfs, and a 64 MB read runs at 456 MB/s against
  193 MB/s. Listing a glob takes one recursive request, recursing only when the
  pattern crosses a level. One client serves flat-namespace and Gen2 accounts,
  which it detects itself, and a custom `account_host` yields both the Blob and
  Data Lake endpoints so a Gen2 account behind a sovereign-cloud or emulator
  endpoint stays reachable. All credential modes carry over: account key, SAS
  token, service principal, and connection string; a connection string's
  `DfsEndpoint` is honoured as given rather than derived. File-level incremental
  selection and cursor identity are unchanged, so no cursors reset. Writing and
  the staging download for a remote database file still use adlfs. Thanks,
  @hampsterx.
- **Azure:** Two behaviour changes follow. `api_version` is no longer accepted on a
  source URI and is rejected with a named error because Arrow pins the API
  version its bundled SDK speaks and offers no override; an emulator enforcing
  the version check must start with `--skipApiVersionCheck`. A source
  connection string now must name its account: one identifying the account by
  endpoint alone (a bare `SharedAccessSignature` with a custom `BlobEndpoint`
  and no `AccountName`) is rejected because the reader uses the storage account
  as the filesystem root. Thanks, @hampsterx.

## 2026/08/18 v0.10.1

### Fixed

- **Azure:** Scope file-level incremental cursors from connection-string sources to
  the parsed storage account and Blob endpoint. Different accounts using the
  same container and glob no longer share a cursor and silently skip files.
  Existing connection-string cursors reset once on upgrade, so the first run
  reads the selection again and `append` loads may duplicate rows; use
  `--full-refresh` for that first upgraded load when duplicates are
  unacceptable. Connection strings still reach adlfs unchanged.

## 2026/08/15 v0.10.0

### Added

- **Filesystem:** Add a `json` format so `.json` files load on every transport in
  the family. A JSON object becomes one row and an array one row per element,
  whether or not the document is pretty-printed; a `.json` file holding
  line-delimited records still loads. `.jsonl` keeps its strict
  one-record-per-line reader. A `#json` URI fragment is now a format hint rather
  than literal text. Thanks, @hampsterx.
- **HTTP:** Serve `http://` and `https://` through the filesystem family, so HTTP
  URLs work with the same formats, format hints, and reader hints as other
  transports. New support includes gzipped and whole-JSON documents, XML, YAML,
  MessagePack, CBOR, BSON, and workbooks; `#format` and `#key=value` fragments
  on the URL; and range reads where the server supports byte ranges instead of
  downloading the whole body. Signed URLs keep working: the query string is part
  of the address, so meaningful escapes such as `%2F` reach the server preserved
  rather than decoded, and the query stays out of record identity, log lines,
  and errors from discovery and whole-body reads. Servers that ignore `Range`,
  or answer chunked without `Content-Length`, are still read whole. Thanks,
  @hampsterx.

### Changed

- **HTTP:** Four behaviour changes for `http://` and `https://`. A rerun with no
  `--incremental-strategy` now appends rather than replaces, matching the family,
  and explicit `append` or `replace` is honoured. `--incremental-key` is rejected
  rather than ignored.
  `--filesystem-incremental` is refused because an HTTP response need not carry
  a `Last-Modified` header and a missing one would read as "just now" and
  reload everything. Connection options can no longer ride the URI query
  string, since that is the address; they are available only when building the
  source object directly, not through `omniload ingest` or `run_ingest`.
  Timeouts stay at 30 seconds, and environment proxy and `.netrc` settings are
  still honoured. Thanks, @hampsterx.

### Fixed

- **Filesystem:** Fix `csv_headless`, which named columns with a Polars argument
  that selects columns instead. Reading a headerless CSV either failed or
  returned a shifted row, whether names came from `--columns` or were generated.
  Thanks, @hampsterx.
- **Filesystem:** Honour a `#format` fragment on a source URI, not only on
  `--source-table`. Reader hints (`#key=value`) already worked on either.
  Thanks, @hampsterx.
- **Filesystem:** Stop discovery failing when a filesystem reports no size for a
  file, as an HTTP response without `Content-Length` does. Thanks, @hampsterx.

## 2026/08/12 v0.9.2

### Fixed

- **Filesystem:** Started honouring `--filesystem-incremental` and `--columns` on every
  transport in the family. They were accepted and then ignored on the fourteen
  schemes that build their resource through the shared locator, among them
  `ftp://`, `smb://`, `oss://`, `oci://`, `webhdfs://`, `dropbox://`,
  `gdrive://`, `sharepoint://` and `dbfs://`. Thanks, @hampsterx.
- **Filesystem:** Stopped passing omniload's own run parameters to fsspec filesystem
  constructors, which fragmented fsspec's instance cache and would be rejected
  by a backend that validates its keyword arguments. A source URI query
  parameter sharing a name with one of those run options is now ignored rather
  than forwarded; the run parameter already took precedence over it, so no
  connection setting changes meaning. Thanks, @hampsterx.

## 2026/08/05 v0.9.1

### Fixed

- **Filesystem:** List and read through every registered scheme, including `r2://`,
  `oss://`, `hdfs://`, `smb://`, `ftp://`, `dbfs://`, `oci://` and `webhdfs://`,
  by resolving a file's modification date from the listing the filesystem client
  returns.

## 2026/08/04 v0.9.0

### Added

- **Connectors:** Added Azure Storage destination support for connection-string
  authentication and custom endpoints.
- **Database:** Load SQLite and DuckDB databases that live on a remote filesystem,
  addressed by their plain object URI, for example
  `s3://analytics/snapshots/events.duckdb`. Thanks, @hampsterx.
- **Filesystem:** Added rsync source connector. Thanks, @oferchen.

### Changed

- **Filesystem:** Treat XLSX and ODS workbooks as multi-table sources by default,
  while preserving one-table loads through explicit worksheet selectors.
  Thanks, @hampsterx.

### Fixed

- **Connectors:** Reject mixed Azure Storage credential modes instead of silently
  ignoring extra fields in source and destination URIs.
- **Filesystem:** Fail ingestion when a concrete source path matches no file while
  keeping unmatched glob selections valid. Thanks, @hampsterx.
- **Filesystem:** Refreshed S3 directory listings between repeated loads so
  file-level incremental runs detect newly uploaded objects.

## 2026/07/27 v0.8.0

### Added

- **Core:** Added real [SCD2] loading when selecting the `scd2` strategy.
  Thanks, @hampsterx.
- **Filesystem:** Added file-level incremental loading.
  Thanks, @hampsterx.
- **Filesystem:** Added support for reading from Databricks, Dropbox,
  FTP, Google Drive, HDFS, OCI, OneDrive, OSS, R2, SharePoint,
  SMB, WebDAV, and WebHDFS.

### Changed

- **Core:** Applied a few bits of internal package refactoring.
- **Filesystem:** Migrated local filesystem access to Apache Arrow.

## 2026/07/16 v0.7.0

### Added

- **Connectors:** Added Azure Blob Storage (`az://`) and Azure Data Lake Storage
  Gen2 (`adls://`, `abfss://`) source and destination adapters, backed by
  `adlfs`. Supports account-key, SAS-token, and service-principal auth.
  Thanks, @hampsterx.
- **Filesystem:** Added `#key=value` reader hint channel to source URIs
  to propagate options to source implementations. Thanks, @hampsterx.
- **Filesystem:** Added readers for CBOR, MessagePack, XML and YAML formats.
  Thanks, @hampsterx.
- **Filesystem:** Added readers for Excel workbook (XLSX) and OpenDocument
  spreadsheet (ODS) formats.

### Changed

- **Dependencies:** Updated to dlt 1.29.

### Fixed

- **Connectors:** Fixed remote filesystem destinations (Azure Blob, GCS, S3)
  aborting at the end of a load because the required `post_load` hook was
  missing from the shared base class. Thanks, @hampsterx.
- **Filesystem:** Fixed and documented semantics of append/replace strategy
  and append/full-refresh behaviour. Thanks, @hampsterx.

## 2026/07/06 v0.6.0

### Added

- **Connectors:** Added `file://` source and destination adapters that
  read and write from/to local CSV / JSONL / Parquet files.
  Thanks, @hampsterx.
- **Filesystem readers:** Added support for BSON. Thanks, @hampsterx.

### Changed

- **Connectors:** Migrated filesystem CSV reader from pandas to Polars.
- **Connectors:** Refactored filesystem internals.

## 2026/07/02 v0.5.0

### Added

- **Connectors:** Added an mq-bridge source for streaming brokers
  (Kafka/NATS/AMQP/MQTT/ZeroMQ/IBM MQ/AWS SQS), via the `<transport>+mqb://`
  URI scheme, with dotted query keys (e.g. `tls.required=true`) for nested
  config such as TLS. Thanks, @marcomq.

### Changed

- **API:** Made option `--source-table` optional to prepare for streaming sources.
- **Connectors:** Centralize file-format to reader mapping across all sources.
  Thanks, @hampsterx.
- **Connectors:** Updated to Asana client v5.
- **Core:** Started using standard Python logger, removed `--quiet` option.
- **Maintenance:** Started using `orjson` across the board.

## 2026/06/25 v0.4.0

### Added

- **Core:** Added lazy-loading adapter module registry, to speed up startup times.

### Changed

- **Maintenance:** Refactored module namespace. If you are using omniload
  as a library, this introduces many breaking changes. However, the new
  layout is much more ergonomic.

## 2026/06/24 v0.3.0

### Added

- **Feature:** Added embeddable `run_ingest()` Python API. Thanks, @hampsterx.

### Changed

- **Dependencies:** Updated to clickhouse-connect v1.
- **Dependencies:** Updated to dlt v1.28.

## 2026/06/21 v0.2.0

### Changed

- **dlt:** Migrated from `ensure_pendulum_datetime` to `ensure_pendulum_datetime_utc`.
- **Kafka:** Expanded `default_msg_processor` into a miniature decoding unit.

## 2026/06/19 v0.1.0

### Changed

- **Dependencies:** Permitted installation of SQLAlchemy 2.0.
- **Dependencies:** Relaxed package requirements across the board.
- **Documentation:** Migrated from VitePress to Sphinx.
- **Runtime:** Used tqdm progress bar instead of spinner.

## 2026/05/17 v0.0.0

### Added

- **Project:** Imported code from [ingestr v0.14.155].

### Changed

- **CI:** Validated on Python 3.14.
- **dlt:** Turned off telemetry due to excessive requests.
- **Documentation:** Trimmed README, copy editing.
- **OCI:** Modernized `Dockerfile`.
- **OCI:** Updated to Python 3.14 and Debian 13 "trixie".
- **Packaging:** Modernized PyPI and OCI publishing.
- **Project:** Make it a library: Streamlined dependencies, now relaxed and inlined.
- **Project:** Migrated from Hatch to vanilla setuptools.
- **Project:** Migrated from Makefile to Poe the Poet.
- **Project:** Standardized version handling.
- **Project:** Started using `versioningit` for versioning.

### Removed

- **Runtime:** Removed interactive mode `--yes`, replaced with `--dry-run`.

[dlt-filesystem]: https://github.com/dlt-contrib/dlt-filesystem
[ingestr v0.14.155]: https://github.com/bruin-data/ingestr/tree/v0.14.155

[SCD2]: https://en.wikipedia.org/wiki/Slowly_changing_dimension#Type_2:_add_new_row
