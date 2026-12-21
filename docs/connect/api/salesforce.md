(salesforce)=

# Salesforce
[Salesforce](https://www.salesforce.com/) is a cloud-based customer relationship management (CRM) platform that helps businesses manage sales, customer interactions, and business processes. It provides tools for sales automation, customer service, marketing, analytics, and application development.

omniload supports Salesforce as a source.

## URI format

The URI format for Salesforce is as follows:
```
salesforce://?username=<username>&password=<password>&token=<token>&domain=<domain>
```

URI parameters:
- `username` is your Salesforce account username.
- `password` is your Salesforce account password.
- `token` is your Salesforce security token.
- `domain` is your Salesforce instance domain (for example, `login`, `test`, or `your-domain.my`). Do **not** include `.salesforce.com`.

You can obtain your security token by logging into your Salesforce account and navigating to the user settings under "Reset My Security Token."

## Setting up a Salesforce Integration

You can obtain an OAuth access token by setting up a connected app in Salesforce and using OAuth 2.0 authentication. For more information, see [Salesforce API Authentication](https://developer.salesforce.com/docs/atlas.en-us.api_rest.meta/api_rest/quickstart_oauth.htm).

## Example

Let's say:
* Your Salesforce username is `user`.
* Your password is `password123`.
* Your security token is `fake_token`.
* Your domain is `your-domain.my`.
* You want to ingest `account` data from your salesforce account
* You want to save this data in a duckdb database `sf.db` under the table `public.account`

You can run the following command to achieve this:
```sh
omniload ingest \
  --source-uri "salesforce://?username=user&password=password123&token=fake_token&domain=your-domain.my" \
  --source-table "account" \
  --dest-uri "duckdb:///sf.db" \
  --dest-table "public.account"
```

## Tables

Salesforce source allows ingesting the following objects into separate tables:

| Table | PK | Inc Key | Inc Strategy | Details |
|-------|----|---------|--------------|---------|
| `sf_user` | id | SystemModstamp | merge | Refers to an individual who has access to a Salesforce org or instance. |
| `user_role` | id | SystemModstamp | merge | A standard object that represents a role within the organization's hierarchy.|
| `opportunity` | id | SystemModstamp | merge | Represents a sales opportunity for a specific account or contact. |
| `opportunity_line_item` | id | SystemModstamp | merge | Represents individual line items or products associated with an Opportunity. |
| `opportunity_contact_role` | id | SystemModstamp | merge | Represents the association between an Opportunity and a Contact. |
| `account` | id | SystemModstamp | merge | Individual or organization that interacts with your business. |
| `contact` | id | SystemModstamp | merge | An individual person associated with an account or organization. |
| `lead` | id | SystemModstamp | merge | Prospective customer/individual/org. that has shown interest in a company's products/services. |
| `campaign` | id | SystemModstamp | merge | Marketing initiative or project designed to achieve specific goals, such as generating leads. |
| `campaign_member` | id | SystemModstamp | merge | Association between a Contact or Lead and a Campaign. |
| `product_2` | id | SystemModstamp | merge | For managing and organizing your product-related data within the Salesforce ecosystem. |
| `pricebook_2` | id | SystemModstamp | merge | Used to manage product pricing and create price books. |
| `pricebook_entry` | id | SystemModstamp | merge | Represents a specific price for a product in a price book. |
| `task` | id | SystemModstamp | merge | Used to track and manage various activities and tasks within the Salesforce platform. |
| `event` | id | SystemModstamp | merge | Used to track and manage calendar-based events, such as meetings, appointments, or calls. |
| `custom:<custom_object_name>` | id | automatic | automatic | Track and store data that’s unique to your organization. For more information about custom objects in Salesforce, read [here](https://developer.salesforce.com/docs/atlas.en-us.object_reference.meta/object_reference/sforce_api_objects_custom_objects.htm)|

Use these as `--source-table` parameters in the `omniload ingest` command.

## Examples
Copy user_role data from Salesforce into a DuckDB database:
```sh
omniload ingest \
  --source-uri "salesforce://?username=<username>&password=<password>&token=<token>&domain=<domain>" \
  --source-table "user_role" \
  --dest-uri "duckdb:///sf.db" \
  --dest-table "public.user_role"
```

Copy custom object data from Salesforce into a DuckDB database:
```sh
omniload ingest \
  --source-uri "salesforce://?username=<username>&password=<password>&token=<token>&domain=<domain>" \
  --source-table "custom:My__Community_Group__c" \
  --dest-uri "duckdb:///sf.db" \
  --dest-table "public.my_community"
```

## Incremental Loading

Salesforce loads records with Bulk API 2.0 and chooses the incremental cursor from the sObject fields: `SystemModstamp` or `LastModifiedDate` load incrementally and merge on `id`, insert-only objects with `CreatedDate` or `LoginTime` append, and objects without a cursor replace their table. Use `--interval-start` and `--interval-end` to bound an interval; an interval without a start loads from the beginning. Records deleted in Salesforce are removed from the destination on merge.

:::{note}
Column types come from the sObject description. Upgrading from an earlier version renames `user`, `product` and `pricebook` to `sf_user`, `product_2` and `pricebook_2`, changes `account` to track `SystemModstamp` and adds primary keys to every table. Existing tables need one `--full-refresh` run.
:::
