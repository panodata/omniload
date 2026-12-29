(smartsheet)=

# Smartsheet

[Smartsheet](https://www.smartsheet.com/) is a software as a service (SaaS) offering for collaboration and work management.

omniload supports Smartsheet as a source and destination.

## URI format

The URI format for Smartsheet is as follows:

```text
smartsheet://?access_token=<access_token>
```

URI parameters:

- `access_token`: Your Smartsheet API access token.

The URI is used to connect to the Smartsheet API for reading and writing data. You can generate an access token in Smartsheet by navigating to Account > Personal Settings > API Access.

## Setting up a Smartsheet Integration

To set up a Smartsheet integration, you'll need an API Access Token.

1. Log in to Smartsheet.
2. Click on "Account" in the bottom left corner, then "Personal Settings".
3. Go to the "API Access" tab.
4. Click "Generate new access token".
5. Give your token a name and click "OK".
6. Copy the generated token. This will be your `access_token`.

The source table you'll use for omniload will be the `sheet_id` of the Smartsheet you want to ingest. You can find the `sheet_id` by opening the sheet in Smartsheet and going to File > Properties. The Sheet ID will be listed there.

Let's say your access token is `llk2k3j4l5k6j7h8g9f0` and the sheet ID is `1234567890123456`, here's a sample command that will copy the data from Smartsheet into a DuckDB database:

```sh
omniload ingest \
    --source-uri 'smartsheet://?access_token=llk2k3j4l5k6j7h8g9f0' \
    --source-table '1234567890123456' \
    --dest-uri 'duckdb:///smartsheet_data.duckdb' \
    --dest-table 'des.my_sheet_data'
```

The result of this command will be a `my_sheet_data` table containing data from your Smartsheet in the `smartsheet_data.duckdb` database.

:::{caution}
As a source, Smartsheet does not support incremental loading. Every time you run the command, the entire sheet will be copied from Smartsheet to the destination. This can be slow for large sheets.
:::

## Using Smartsheet as a destination

The destination appends rows to an existing sheet. `--dest-table` is the
target sheet ID. The sheet's columns must already exist: the destination
matches input columns to column titles and refuses a column the sheet does
not have.

Only `append` is supported. Pass `--incremental-strategy append`; `replace`,
the merge strategies, and `--full-refresh` are refused before loading.

```sh
omniload ingest \
    --source-uri 'csv:///path/to/tasks.csv' \
    --source-table 'tasks' \
    --dest-uri 'smartsheet://?access_token=<access_token>' \
    --dest-table '1234567890123456' \
    --incremental-strategy append
```

Values are converted using the destination column's Smartsheet type. `DATE`
values must use `YYYY-MM-DD`. `DATETIME` and `ABSTRACT_DATETIME` values must use
the extended ISO 8601 form with a `T` separator. Whole numbers outside
Smartsheet's numeric range of -9007199254740992 to 9007199254740992 are written
as text. Text values longer than 4000 characters, values that cannot be
represented, and `MULTI_CONTACT_LIST` and `MULTI_PICKLIST` columns are refused
before their batch is written. Smartsheet counts most emoji as two characters.

:::{caution}
`append` adds rows on every run. Sources that default to `append`, such as
`csv://`, will add duplicate rows when you run the same load twice.

A load writes one batch at a time. If a later batch fails validation, earlier
batches stay in the sheet, and a corrected rerun can add them again. Sources
that set their own `replace` disposition and ignore `--incremental-strategy`
cannot load into a sheet yet.
:::
