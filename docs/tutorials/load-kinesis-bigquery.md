# Load data from Amazon Kinesis to Google BigQuery

Read records from an Amazon Kinesis stream and load them into a Google BigQuery
dataset with omniload.

## Prerequisites

- {ref}`Install omniload <installation>`.
- An AWS account with a Kinesis stream and an IAM user that can read it.
- A Google Cloud project with BigQuery enabled and a service account JSON file.

## Configure the source

Kinesis records are read from the stream named by `--source-table`. The stream
name can also be a full [StreamARN].

```text
kinesis://?aws_access_key_id=<YOUR_KEY_ID>&aws_secret_access_key=<YOUR_SECRET_KEY>&region_name=<YOUR_REGION>
```

- `aws_access_key_id`: AWS access key with Kinesis read access.
- `aws_secret_access_key`: Matching AWS secret access key.
- `region_name`: AWS region that hosts the stream.

By default omniload reads from the beginning of the stream. Use
`--interval-start` to start from a later time.

## Configure the destination

The BigQuery destination URI names the project, the service account file, and
optionally the dataset location:

```text
bigquery://<project-name>?credentials_path=/path/to/service/account.json&location=<location>
```

`--dest-table` uses the `dataset.table` form.

## Run the ingestion

```shell
omniload ingest \
    --source-uri 'kinesis://?aws_access_key_id=<YOUR_KEY_ID>&aws_secret_access_key=<YOUR_SECRET_KEY>&region_name=eu-central-1' \
    --source-table 'kinesis_stream_name' \
    --dest-uri 'bigquery://project-name?credentials_path=/path/to/service/account.json' \
    --dest-table 'dataset.results'
```

## Verify the result

Open the [BigQuery console](https://console.cloud.google.com/bigquery), select
the project and dataset, and inspect the table in the **Preview** tab. Or query
it directly:

```sql
SELECT *
FROM `project-name.dataset.results`
LIMIT 100;
```

## Next steps

- Read the {ref}`Kinesis connector <kinesis>` and {ref}`BigQuery connector
  <bigquery>` pages for all options and supported tables.
- Use `--dry-run` to check the request before a scheduled run.
- Learn about {ref}`incremental loading <incremental-loading>` to keep the
  destination up to date.

[StreamARN]: https://docs.aws.amazon.com/kinesis/latest/APIReference/API_StreamDescription.html#Streams-Type-StreamDescription-StreamARN
