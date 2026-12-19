# Load data from Stripe to PostgreSQL

Load Stripe events into a PostgreSQL table with omniload.

## Prerequisites

- {ref}`Install omniload <installation>`.
- A Stripe account with access to its API secret key.
- A PostgreSQL database and a user that can create or write tables.

## Configure the source

In the [Stripe dashboard](https://dashboard.stripe.com), open **Developers →
API keys** and reveal the secret key.

```text
stripe://?api_key=<YOUR_STRIPE_SECRET_KEY>
```

Request the `event` resource with `--source-table`. The
{ref}`Stripe connector <stripe>` also supports other tables and table name
suffixes for sync and incremental modes.

## Configure the destination

PostgreSQL uses the standard connection URI:

```text
postgresql://<username>:<password>@<host>:<port>/<database-name>?sslmode=<sslmode>
```

Set `sslmode` to match your server's TLS configuration, for example `require`.
`--dest-table 'dest.events'` writes the rows to the `events` table in the
`dest` schema.

## Run the ingestion

```shell
omniload ingest \
    --source-uri 'stripe://?api_key=<YOUR_STRIPE_SECRET_KEY>' \
    --source-table 'event' \
    --dest-uri 'postgresql://<username>:<password>@<host>:<port>/<database-name>?sslmode=require' \
    --dest-table 'dest.events'
```

## Verify the result

Query the table with `psql`, or connect with your preferred PostgreSQL client:

```shell
psql 'postgresql://<username>:<password>@<host>:<port>/<database-name>?sslmode=require' \
    -c 'select * from dest.events limit 10'
```

## Next steps

- Read the {ref}`Stripe connector <stripe>` and {ref}`PostgreSQL connector
  <postgresql>` pages for all options and supported tables.
- Use `--dry-run` to validate the request before a scheduled run.
- Learn about {ref}`incremental loading <incremental-loading>` to keep the
  table up to date.
