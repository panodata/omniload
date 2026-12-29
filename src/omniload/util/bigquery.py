"""Compatibility helpers for running against the BigQuery emulator.

The Google clients read ``BIGQUERY_EMULATOR_HOST`` to redirect REST requests, but
dlt and sqlalchemy-bigquery still require credentials and expect several responses
the emulator (goccy/bigquery-emulator) does not produce:
- analysis errors come back as retryable ``jobInternalError`` responses;
- an empty dataset has no ``INFORMATION_SCHEMA`` views;
- load job metadata omits ``statistics.load.outputRows``;
- resumable loads only accept uncompressed files.

The shims below are installed once and defer to the original behavior whenever the
emulator environment variable is unset.
"""

from __future__ import annotations

import inspect
import os
import threading
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from dlt.common.configuration.specs import GcpOAuthCredentials

EMULATOR_HOST_ENV = "BIGQUERY_EMULATOR_HOST"
_DEFAULT_PROJECT = "test"
_EMULATOR_CREDENTIAL_PLACEHOLDER = "emulator"  # noqa: S105
_EMULATOR_CAPABILITIES_ATTR = "_omniload_bigquery_emulator"
_configured = False
_configure_lock = threading.Lock()


def emulator_enabled() -> bool:
    """Return whether the BigQuery emulator endpoint is configured."""
    return bool(os.environ.get(EMULATOR_HOST_ENV))


def _emulator_file_format_selector(
    preferred: Any,
    supported: Any,
    table_schema: Any = None,
) -> tuple[Any, Any]:
    """Install emulator shims in normalize workers and keep format selection."""
    ensure_emulator_compatibility()
    return preferred, supported


def mark_emulator_destination(destination: Any) -> Any:
    """Mark destination capabilities so emulator writer settings follow this run."""
    original_capabilities = destination.capabilities

    def capabilities(*args: Any, **kwargs: Any) -> Any:
        caps = original_capabilities(*args, **kwargs)
        setattr(caps, _EMULATOR_CAPABILITIES_ATTR, True)
        if caps.loader_file_format_selector is None:
            caps.loader_file_format_selector = _emulator_file_format_selector
        return caps

    destination.capabilities = capabilities
    return destination


def emulator_endpoint() -> str:
    """Return the emulator REST endpoint with an explicit HTTP scheme."""
    endpoint = os.environ[EMULATOR_HOST_ENV]
    if not endpoint.startswith(("http://", "https://")):
        endpoint = f"http://{endpoint}"
    return endpoint.rstrip("/")


def emulator_credentials(project_id: str | None) -> "GcpOAuthCredentials":
    """Build dlt credentials backed by AnonymousCredentials for the emulator."""
    from dlt.common.configuration.specs import GcpOAuthCredentials

    class EmulatorCredentials(GcpOAuthCredentials):
        def to_native_credentials(self) -> Any:
            from google.auth.credentials import AnonymousCredentials

            return AnonymousCredentials()

    # dlt treats a resolved configuration instance as an explicit field value, so mark
    # it resolved; the placeholder fields are never used to authenticate.
    return EmulatorCredentials(
        project_id=project_id or _DEFAULT_PROJECT,
        client_id=_EMULATOR_CREDENTIAL_PLACEHOLDER,
        client_secret=_EMULATOR_CREDENTIAL_PLACEHOLDER,
        refresh_token=_EMULATOR_CREDENTIAL_PLACEHOLDER,
        token=_EMULATOR_CREDENTIAL_PLACEHOLDER,
    ).resolve()


def ensure_emulator_compatibility() -> None:
    """Install emulator compatibility shims and normalize the configured endpoint."""
    global _configured
    if not emulator_enabled():
        return
    # The Google client reads the host verbatim and needs an explicit scheme.
    # Normalize on every call so a value set later in the process remains valid.
    os.environ[EMULATOR_HOST_ENV] = emulator_endpoint()
    if _configured:
        return
    with _configure_lock:
        if _configured:
            return

        _patch_google_retry()
        _patch_google_load_job()
        _patch_dlt()
        _patch_sqlalchemy_bigquery()
        _patch_dlt_compression()
        _configured = True


def _patch_google_retry() -> None:
    """Do not retry emulator analysis failures as transient job errors."""
    from google.cloud.bigquery import retry as bq_retry

    def wrap(retry_obj: Any) -> None:
        original = retry_obj._predicate

        def predicate(exc: Exception) -> bool:
            if emulator_enabled() and _is_emulator_analysis_error(exc):
                return False
            return bool(original(exc))

        retry_obj._predicate = predicate

    for name in ("DEFAULT_JOB_RETRY", "_DEFAULT_QUERY_JOB_INSERT_RETRY"):
        retry_obj = getattr(bq_retry, name, None)
        if retry_obj is not None:
            wrap(retry_obj)


def _is_emulator_analysis_error(exc: Exception) -> bool:
    """Return whether exception is a non-transient emulator job error."""
    errors = getattr(exc, "errors", None)
    if not errors:
        return False
    try:
        return errors[0].get("reason") == "jobInternalError"
    except (AttributeError, IndexError, KeyError, TypeError):
        return False


def _patch_google_load_job() -> None:
    """Report a completed emulator load as zero rows when it omits outputRows."""
    from google.cloud.bigquery.job.load import LoadJob

    original = LoadJob.output_rows.fget

    def output_rows(self: Any) -> Any:
        value = original(self)
        if (
            value is None
            and emulator_enabled()
            and self.error_result is None
            and self.state == "DONE"
        ):
            return 0
        return value

    LoadJob.output_rows = property(output_rows)  # ty: ignore[invalid-assignment]


def _patch_dlt() -> None:
    """Map emulator missing-table errors and empty information schema like BigQuery."""
    from dlt.destinations.exceptions import (
        DatabaseTerminalException,
        DatabaseUndefinedRelation,
    )
    from dlt.destinations.impl.bigquery.bigquery import BigQueryClient
    from dlt.destinations.impl.bigquery.sql_client import BigQuerySqlClient

    original_make_exception = BigQuerySqlClient._make_database_exception.__func__

    @classmethod
    def make_database_exception(cls: Any, ex: Exception) -> Exception:
        if emulator_enabled() and cls.is_dbapi_exception(ex):
            cloud_ex = ex.args[0]
            reason = cls._get_reason_from_errors(cloud_ex)
            message = str(cloud_ex)
            if reason == "jobInternalError":
                if "Table not found" in message or "Dataset" in message:
                    return DatabaseUndefinedRelation(ex)
                return DatabaseTerminalException(ex)
        return original_make_exception(cls, ex)

    BigQuerySqlClient._make_database_exception = make_database_exception  # ty: ignore[invalid-assignment]

    original_get_storage_tables = BigQueryClient.get_storage_tables

    def get_storage_tables(self: Any, table_names: Any) -> Any:
        names = list(table_names)
        try:
            yield from original_get_storage_tables(self, names)
        except DatabaseUndefinedRelation:
            if not emulator_enabled():
                raise
            # The emulator reports a missing INFORMATION_SCHEMA view until the
            # dataset has its first table; BigQuery returns no rows instead.
            for name in names:
                yield name, {}

    BigQueryClient.get_storage_tables = get_storage_tables

    original_execute_many = BigQuerySqlClient.execute_many

    def execute_many(self: Any, statements: Any, *args: Any, **kwargs: Any) -> Any:
        if not emulator_enabled():
            return original_execute_many(self, statements, *args, **kwargs)
        results = []
        for statement in statements:
            result = self.execute_sql(statement, *args, **kwargs)
            if result is not None:
                results.append(result)
        return results

    BigQuerySqlClient.execute_many = execute_many


def _patch_sqlalchemy_bigquery() -> None:
    """Point sqlalchemy-bigquery's client builder at the emulator."""
    from google.api_core.client_options import ClientOptions
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import bigquery
    from sqlalchemy_bigquery import _helpers

    original = _helpers.create_bigquery_client
    supports_client_options = "client_options" in inspect.signature(original).parameters

    def create_bigquery_client(
        credentials_info: dict | None = None,
        credentials_path: str | None = None,
        credentials_base64: str | None = None,
        default_query_job_config: Any = None,
        location: str | None = None,
        project_id: str | None = None,
        user_agent: Any = None,
        client_options: Any = None,
    ) -> Any:
        if not emulator_enabled():
            kwargs: dict[str, Any] = {
                "credentials_info": credentials_info,
                "credentials_path": credentials_path,
                "credentials_base64": credentials_base64,
                "default_query_job_config": default_query_job_config,
                "location": location,
                "project_id": project_id,
                "user_agent": user_agent,
            }
            if supports_client_options:
                kwargs["client_options"] = client_options
            return original(**kwargs)
        project = (
            project_id or os.environ.get("GOOGLE_CLOUD_PROJECT") or _DEFAULT_PROJECT
        )
        return bigquery.Client(
            project=project,
            credentials=AnonymousCredentials(),
            location=location or "US",
            default_query_job_config=default_query_job_config,
            client_info=_helpers.google_client_info(user_agent=user_agent),
            client_options=ClientOptions(api_endpoint=emulator_endpoint()),
        )

    _helpers.create_bigquery_client = create_bigquery_client  # ty: ignore[invalid-assignment]


def _patch_dlt_compression() -> None:
    """Disable gzip compression for the emulator destination's writers."""
    from dlt.common.configuration.container import Container
    from dlt.common.data_writers.buffered import BufferedDataWriter
    from dlt.common.destination import DestinationCapabilitiesContext

    original_init = BufferedDataWriter.__init__

    def init(
        self: Any,
        writer_spec: Any,
        file_name_template: str,
        **kwargs: Any,
    ) -> None:
        caps = Container().get(DestinationCapabilitiesContext)
        if emulator_enabled() and getattr(caps, _EMULATOR_CAPABILITIES_ATTR, False):
            kwargs["disable_compression"] = True
        original_init(self, writer_spec, file_name_template, **kwargs)

    BufferedDataWriter.__init__ = init
