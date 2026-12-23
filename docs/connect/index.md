(connectors)=
(adapters)=
(sources)=
(destinations)=
(sources-and-destinations)=

# Connectors

:::{div} sd-text-muted
Copy data between any source and any destination.
:::

Browse connectors by category or inspect the connector matrix below. See
{ref}`Connector and ecosystem taxonomy <connector-taxonomy>` for the
definitions behind the categories and related ecosystem topics.
Feel free to [create an issue][Issues] if you'd like to see support for another source or destination.

## Categories

:::::{grid} 2 3 3 5
:gutter: 2
:padding: 0

::::{grid-item-card}
:link: connectors-database
:link-type: ref
:img-top: /_static/logo/category-database.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Database
::::

::::{grid-item-card}
:link: connectors-filesystem
:link-type: ref
:img-top: /_static/logo/category-filesystem.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Filesystem
::::

::::{grid-item-card}
:link: connectors-stream
:link-type: ref
:img-top: /_static/logo/category-stream.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Stream
::::

::::{grid-item-card}
:link: connectors-api
:link-type: ref
:img-top: /_static/logo/category-api.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
API
::::

::::{grid-item-card}
:link: connectors-format
:link-type: ref
:img-top: /_static/logo/category-format.svg
:class-img-top: connector-logo
:class-item: sd-fs-1 sd-text-center
:class-footer: sd-fs-5 sd-font-weight-bold
+++
Format
::::
:::::

(connector-matrix)=
## Connector matrix

Each row links to the connector page. Formats are listed in the
{ref}`filesystem format table <file-formats>`.

### Database

| Connector | Source | Destination |
|:----------|:------:|:-----------:|
| {ref}`Athena <athena>` | ✅ | ✅ |
| {ref}`BigQuery <bigquery>` | ✅ | ✅ |
| {ref}`ClickHouse <clickhouse>` | ✅ | ✅ |
| {ref}`Couchbase <couchbase>` | ✅ | - |
| {ref}`CrateDB <cratedb>` | ✅ | ✅ |
| {ref}`Databricks warehouse <databricks-warehouse>` | ✅ | ✅ |
| {ref}`IBM Db2 <db2>` | ✅ | - |
| {ref}`DuckDB <duckdb>` | ✅ | ✅ |
| {ref}`DynamoDB <dynamodb>` | ✅ | - |
| {ref}`Elasticsearch <elasticsearch>` | ✅ | ✅ |
| {ref}`Exasol <exasol>` | ✅ | - |
| {ref}`InfluxDB <influxdb>` | ✅ | - |
| {ref}`MongoDB <mongodb>` | ✅ | ✅ |
| {ref}`MotherDuck <motherduck>` | ✅ | ✅ |
| {ref}`Microsoft SQL Server <mssql>` | ✅ | ✅ |
| {ref}`MySQL <mysql>` | ✅ | ✅ |
| {ref}`Oracle <oracle>` | ✅ | ❌ |
| {ref}`PostgreSQL <postgresql>` | ✅ | ✅ |
| {ref}`Amazon Redshift <redshift>` | ✅ | ✅ |
| {ref}`SAP HANA <sap-hana>` | ✅ | ❌ |
| {ref}`Snowflake <snowflake>` | ✅ | ✅ |
| {ref}`GCP Spanner <spanner>` | ✅ | - |
| {ref}`SQL queries <sql>` | ✅ | - |
| {ref}`SQLite <sqlite>` | ✅ | ✅ |
| {ref}`Trino <trino>` | ✅ | ✅ |
| {ref}`Turso <turso>` | ✅ | ✅ |

### Filesystem

| Connector | Source | Destination |
|:----------|:------:|:-----------:|
| {ref}`Azure Storage <azure-storage>` | ✅ | ✅ |
| {ref}`Databricks files <dbfs>` | ✅ | ❌ |
| {ref}`Delta Lake <deltalake>` | ✅ | ✅ |
| {ref}`Dropbox <dropbox>` | ✅ | ❌ |
| {ref}`File <file>` | ✅ | ✅ |
| {ref}`FTP <ftp>` | ✅ | ❌ |
| {ref}`Google Storage <gcs>` | ✅ | ✅ |
| {ref}`Google Drive <gdrive>` | ✅ | ❌ |
| {ref}`HDFS <hdfs>` | ✅ | ❌ |
| {ref}`HTTP <http>` | ✅ | ❌ |
| {ref}`Nextcloud <nextcloud>` | ✅ | ❌ |
| {ref}`OneDrive <onedrive>` | ✅ | ❌ |
| {ref}`Oracle Cloud <oracle-oci>` | ✅ | ❌ |
| {ref}`Alibaba OSS <oss>` | ✅ | ❌ |
| {ref}`Cloudflare R2 <r2>` | ✅ | ❌ |
| {ref}`rsync <rsync>` | ✅ | ❌ |
| {ref}`Amazon S3 <s3>` | ✅ | ✅ |
| {ref}`SFTP <sftp>` | ✅ | ❌ |
| {ref}`SharePoint <sharepoint>` | ✅ | ❌ |
| {ref}`SMB <smb>` | ✅ | ❌ |
| {ref}`WebDAV <webdav>` | ✅ | ❌ |
| {ref}`WebHDFS <webhdfs>` | ✅ | ❌ |

### Stream

| Connector | Source | Destination |
|:----------|:------:|:-----------:|
| {ref}`AMQP <amqp>` | ✅ | - |
| {ref}`IBM MQ <ibm-mq>` | ✅ | - |
| {ref}`Apache Kafka <kafka>` | ✅ | - |
| {ref}`Amazon Kinesis <kinesis>` | ✅ | - |
| {ref}`mq-bridge <mq-bridge>` | ✅ | - |
| {ref}`MQTT <mqtt>` | ✅ | - |
| {ref}`NATS <nats>` | ✅ | - |
| {ref}`Apache Pulsar <pulsar>` | ✅ | - |
| {ref}`RabbitMQ <rabbitmq>` | ✅ | - |
| {ref}`Redis Streams <redis-streams>` | ✅ | - |
| {ref}`Amazon SQS <sqs>` | ✅ | - |
| {ref}`WebSocket <websocket>` | ✅ | - |
| {ref}`ZeroMQ <zeromq>` | ✅ | - |

### API

| Connector | Source | Destination |
|:----------|:------:|:-----------:|
| {ref}`Adjust <adjust>` | ✅ | - |
| {ref}`Airtable <airtable>` | ✅ | - |
| {ref}`Allium <allium>` | ✅ | - |
| {ref}`Anthropic <anthropic>` | ✅ | - |
| {ref}`Apple Ads <appleads>` | ✅ | - |
| {ref}`AppLovin <applovin>` | ✅ | - |
| {ref}`AppLovin MAX <applovin_max>` | ✅ | - |
| {ref}`AppsFlyer <appsflyer>` | ✅ | - |
| {ref}`App Store <appstore>` | ✅ | - |
| {ref}`Asana <asana>` | ✅ | - |
| {ref}`Attio <attio>` | ✅ | - |
| {ref}`Bruin <bruin>` | ✅ | - |
| {ref}`Chess.com <chess>` | ✅ | - |
| {ref}`ClickUp <clickup>` | ✅ | - |
| {ref}`Cursor <cursor>` | ✅ | - |
| {ref}`Customer.io <customerio>` | ✅ | - |
| {ref}`Docebo <docebo>` | ✅ | - |
| {ref}`Dune <dune>` | ✅ | - |
| {ref}`Facebook Ads <facebook-ads>` | ✅ | - |
| {ref}`Fireflies.ai <fireflies>` | ✅ | - |
| {ref}`Fluxx <fluxx>` | ✅ | - |
| {ref}`Frankfurter API <frankfurter>` | ✅ | - |
| {ref}`Freshdesk <freshdesk>` | ✅ | - |
| {ref}`FundraiseUp <fundraiseup>` | ✅ | - |
| {ref}`G2 <g2>` | ✅ | - |
| {ref}`GitHub <github>` | ✅ | - |
| {ref}`Google Ads <google-ads>` | ✅ | - |
| {ref}`Google Analytics <google-analytics>` | ✅ | - |
| {ref}`Google Sheets <google-sheets>` | ✅ | - |
| {ref}`Gorgias <gorgias>` | ✅ | - |
| {ref}`Hostaway <hostaway>` | ✅ | - |
| {ref}`HubSpot <hubspot>` | ✅ | - |
| {ref}`Indeed <indeed>` | ✅ | - |
| {ref}`Intercom <intercom>` | ✅ | - |
| {ref}`Internet Society Pulse <isoc-pulse>` | ✅ | - |
| {ref}`Jira <jira>` | ✅ | - |
| {ref}`JobTread <jobtread>` | ✅ | - |
| {ref}`Klaviyo <klaviyo>` | ✅ | - |
| {ref}`Linear <linear>` | ✅ | - |
| {ref}`LinkedIn Ads <linkedin_ads>` | ✅ | - |
| {ref}`Mailchimp <mailchimp>` | ✅ | - |
| {ref}`Mixpanel <mixpanel>` | ✅ | - |
| {ref}`Monday.com <monday>` | ✅ | - |
| {ref}`Notion <notion>` | ✅ | - |
| {ref}`Personio <personio>` | ✅ | - |
| {ref}`PhantomBuster <phantombuster>` | ✅ | - |
| {ref}`Pinterest <pinterest>` | ✅ | - |
| {ref}`Pipedrive <pipedrive>` | ✅ | - |
| {ref}`Plus Vibe AI <plusvibeai>` | ✅ | - |
| {ref}`PostHog <posthog>` | ✅ | - |
| {ref}`Primer <primer>` | ✅ | - |
| {ref}`QuickBooks <quickbooks>` | ✅ | - |
| {ref}`Reddit Ads <reddit_ads>` | ✅ | - |
| {ref}`RevenueCat <revenuecat>` | ✅ | - |
| {ref}`Salesforce <salesforce>` | ✅ | - |
| {ref}`Shopify <shopify>` | ✅ | - |
| {ref}`Slack <slack>` | ✅ | - |
| {ref}`Smartsheet <smartsheet>` | ✅ | ✅ |
| {ref}`Snapchat Ads <snapchat-ads>` | ✅ | - |
| {ref}`Socrata <socrata>` | ✅ | - |
| {ref}`Solidgate <solidgate>` | ✅ | - |
| {ref}`Stripe <stripe>` | ✅ | - |
| {ref}`SurveyMonkey <surveymonkey>` | ✅ | - |
| {ref}`TikTok Ads <tiktok-ads>` | ✅ | - |
| {ref}`Trustpilot <trustpilot>` | ✅ | - |
| {ref}`Wise <wise>` | ✅ | - |
| {ref}`Zendesk <zendesk>` | ✅ | - |
| {ref}`Zoom <zoom>` | ✅ | - |


```{toctree}
:maxdepth: 1
:hidden:
database/index
filesystem/index
stream/index
api/index
format/index
```


[Issues]: https://github.com/panodata/omniload/issues
