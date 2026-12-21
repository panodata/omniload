from datetime import datetime, timezone
from urllib.parse import parse_qs, urlparse

import dlt

from omniload.error import ValidationError

# Resources of the dlt Jira source, see `omniload.source.jira.adapter.jira`.
RESOURCES = (
    "issues",
    "issue_comments",
    "issue_changelogs",
    "worklogs",
    "issue_fields",
    "users",
    "workflows",
    "workflow_statuses",
    "projects",
)

# Resources whose rows are selected by an incremental cursor and accept an interval.
INCREMENTAL_RESOURCES = {
    "issues",
    "issue_comments",
    "issue_changelogs",
    "worklogs",
}

# Start bound for an interval that only has an end, matching the source all-time default.
EARLY_START = datetime(1970, 1, 1, tzinfo=timezone.utc)

# Tables of earlier connector versions, with where their data lives now.
REMOVED_TABLES = {
    "issue_types": "it is now the 'projects__issue_types' child table of 'projects'",
    "statuses": "use 'workflow_statuses' instead",
    "priorities": "it is now a column on 'issues'",
    "resolutions": "it is now a column on 'issues'",
    "project_versions": "it has no replacement",
    "project_components": "it has no replacement",
    "events": "it has no replacement",
}


class JiraSource:
    resources = list(RESOURCES)

    def handles_incrementality(self) -> bool:
        return True

    def declared_merge_key_resource(self, uri: str, table: str) -> str | None:
        """Return ``issue_comments``, the resource merged on its issue key."""
        if table.split(":", 1)[0] == "issue_comments":
            return "issue_comments"
        return None

    def dlt_source(self, uri: str, table: str, **kwargs):
        if kwargs.get("incremental_key") or kwargs.get("requested_incremental_key"):
            raise ValueError(
                "Jira takes care of incrementality on its own, you should not provide incremental_key"
            )

        parsed_uri = urlparse(uri)
        params = parse_qs(parsed_uri.query)

        hostname = parsed_uri.hostname
        if not hostname:
            raise ValueError("Jira host must be specified in the URI")
        if not hostname.endswith(".atlassian.net"):
            raise ValueError(
                f"Only Jira Cloud sites are supported: the host '{hostname}' must end "
                "in '.atlassian.net'"
            )

        # The verified source expects the subdomain of the Atlassian Cloud site.
        subdomain = hostname.removesuffix(".atlassian.net")
        email = params.get("email")
        api_token = params.get("api_token")

        if not email:
            raise ValueError("email must be specified in the URI query parameters")

        if not api_token:
            raise ValueError("api_token is required for connecting to Jira")

        flags = {
            "skip_archived": False,
        }
        if ":" in table:
            table, rest = table.split(":", 1)
            for k in rest.split(":"):
                flags[k] = True

        if table in REMOVED_TABLES:
            raise ValueError(
                f"Jira table '{table}' is no longer available: {REMOVED_TABLES[table]}."
            )
        if table not in self.resources:
            raise ValueError(
                f"Resource '{table}' is not supported for Jira source yet, if you are interested in it please create a GitHub issue at https://github.com/panodata/omniload"
            )

        interval_start = kwargs.get("interval_start")
        interval_end = kwargs.get("interval_end")
        if (interval_start or interval_end) and table not in INCREMENTAL_RESOURCES:
            raise ValidationError(
                f"Jira table '{table}' does not support --interval-start/--interval-end; "
                "only incremental tables accept an interval: "
                + ", ".join(sorted(INCREMENTAL_RESOURCES))
                + "."
            )

        source_kwargs = {
            "subdomain": subdomain,
            "email": email[0],
            "api_token": api_token[0],
        }
        if interval_start or interval_end:
            start_date = interval_start or EARLY_START
            source_kwargs["start_date"] = start_date
            if interval_end is not None:
                # An incremental without a cursor path customizes the default `updated`
                # incremental of the source, here its end bound.
                source_kwargs["incremental"] = dlt.sources.incremental(
                    initial_value=start_date,
                    end_value=interval_end,
                )

        from omniload.source.jira.adapter import jira

        src = jira(**source_kwargs)  # ty: ignore[invalid-argument-type]
        if flags["skip_archived"]:
            src.projects.add_filter(lambda p: not p.get("archived", False))
        return src.with_resources(table)
