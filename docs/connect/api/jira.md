(jira)=

# Jira

[Jira](https://www.atlassian.com/software/jira) is a proprietary issue tracking product developed by Atlassian that allows bug tracking and agile project management.

omniload supports Jira as a source through [Jira's Cloud REST API](https://developer.atlassian.com/cloud/jira/platform/rest/v3/).

## URI format

The URI format for Jira is:

```text
jira://your-domain.atlassian.net?email=<email>&api_token=<api_token>
```

URI parameters:
- `email`: the email address used for authentication with the Jira API
- `api_token`: the API token for authentication (required for Jira Cloud)

## Example usage

Assuming your Jira domain is `company.atlassian.net`, email is `user@company.com`, and API token is `ATATT3xFfGF0...`, you can ingest issues into DuckDB using:

```bash
omniload ingest \
  --source-uri 'jira://company.atlassian.net?email=user@company.com&api_token=ATATT3xFfGF0...' \
  --source-table 'issues' \
  --dest-uri duckdb:///jira.duckdb \
  --dest-table 'dest.issues'
```

## Authentication

To connect to Jira, you need:

1. **Email**: Your Atlassian account email
2. **API Token**: Create one from your [Atlassian Account Settings](https://id.atlassian.com/manage-profile/security/api-tokens)

## Tables

Jira source allows ingesting the following tables:

| Table | PK | Inc Key | Inc Strategy | Details |
| ----- | -- | ------- | ------------ | ------- |
| `issues` | id | updated | merge | Issues loaded incrementally from the `updated` field. Each Jira field is a top-level column named by its field ID. |
| `issue_comments` | id | - | merge | Comments of the issues loaded by `issues`, including edits and deletions. |
| `issue_changelogs` | id | - | merge | Changelog entries of the issues loaded by `issues`. |
| `worklogs` | id | updated | merge | Worklogs changed since the last run, including deletions. |
| `issue_fields` | id | - | replace | Names, schemas and JQL clause names of all issue fields. |
| `users` | account_id | - | replace | Fetches active, inactive and deleted users from your Jira instance. |
| `workflows` | id | - | replace | Fetches the workflows of your Jira instance. |
| `workflow_statuses` | status_reference | - | replace | Fetches the statuses referenced by workflows. |
| `projects` | id | - | replace | Fetches the projects of your Jira instance. |

Use these as the `--source-table` parameter in the `omniload ingest` command.

The `attachment`, `issuelinks`, `votes` and `watches` fields are skipped on `issues` by default because they cap bulk issue fetches at 100 issues. Comments and worklogs are loaded by their own tables.

`workflows` and `workflow_statuses` need the "Administer Jira" permission, or a project-level permission for project workflows. Other tables need the "Browse projects" permission.

## Filtering archived projects

`projects` can be suffixed with `:skip_archived` to filter out archived projects.

For instance:
```bash
omniload ingest \
  --source-uri 'jira://company.atlassian.net?email=user@company.com&api_token=ATATT3xFfGF0...' \
  --source-table 'projects:skip_archived' \
  --dest-uri duckdb:///jira.duckdb \
  --dest-table 'dest.live_projects'
```

Will only load non-archived projects.

## Incremental Loading

`issues`, `issue_comments`, `issue_changelogs` and `worklogs` load incrementally and merge into their destination tables. Use `--interval-start` and `--interval-end` to bound an interval; an interval without a start loads from the beginning. On the first run, an interval without an end loads from the start through the current time; on later runs the saved cursor takes over, and `--interval-start` alone does not rewind it. Passing `--interval-end` as well re-reads the bounded interval and leaves the saved cursor unchanged. The replace tables (`issue_fields`, `users`, `workflows`, `workflow_statuses` and `projects`) do not accept an interval.

:::{note}
Upgrading from an earlier version changes the `issues` table columns and adds new tables. Run once with `--full-refresh` to recreate the affected destination tables. Earlier versions loaded `issue_types`, `statuses`, `priorities`, `resolutions`, `project_versions`, `project_components` and `events`; these tables are no longer available. `statuses` is now `workflow_statuses`, issue types are in the `projects__issue_types` child table, priority and resolution are columns on `issues`, and the other three have no replacement.
:::
