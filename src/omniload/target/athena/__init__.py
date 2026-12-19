from urllib.parse import parse_qs, quote, urlparse

import dlt

from omniload.core.tablename import three_level
from omniload.target.model import GenericSqlDestination


class AthenaDestination(GenericSqlDestination):
    table_capability = three_level("athena")

    def _resolve(self, uri: str):
        """Resolve the Athena bucket, credentials, and query parameters from a URI."""
        encoded_uri = quote(uri, safe=":/?&=")
        source_fields = urlparse(encoded_uri)
        source_params = parse_qs(source_fields.query)

        bucket = source_params.get("bucket", [None])[0]
        if not bucket:
            raise ValueError("A bucket is required to connect to Athena.")

        if not bucket.startswith("s3://"):
            bucket = f"s3://{bucket}"

        bucket = bucket.rstrip("/")

        access_key_id = source_params.get("access_key_id", [None])[0]
        secret_access_key = source_params.get("secret_access_key", [None])[0]
        session_token = source_params.get("session_token", [None])[0]
        profile_name = source_params.get("profile", ["default"])[0]
        region_name = source_params.get("region_name", [None])[0]

        if not access_key_id and not secret_access_key:
            import botocore.session

            session = botocore.session.Session(profile=profile_name)
            default = session.get_credentials()
            if not profile_name:
                raise ValueError(
                    "You have to either provide access_key_id and secret_access_key pair or a valid AWS profile name."
                )
            access_key_id = default.access_key
            secret_access_key = default.secret_key
            session_token = default.token
            if region_name is None:
                region_name = session.get_config_variable("region")

        if not region_name:
            raise ValueError("The region_name is required to connect to Athena.")

        from dlt.common.configuration.specs import AwsCredentials

        credentials = AwsCredentials(
            aws_access_key_id=access_key_id,  # type: ignore
            aws_secret_access_key=secret_access_key,  # type: ignore
            aws_session_token=session_token,
            region_name=region_name,
        )
        return bucket, credentials, source_params

    def dlt_dest(self, uri: str, **kwargs):
        bucket, credentials, source_params = self._resolve(uri)

        dest_table = kwargs.get("dest_table", None)
        if not dest_table:
            raise ValueError("A destination table is required to connect to Athena.")

        parsed_table = self.parse_table(uri, dest_table)
        query_result_path = f"{bucket}/{parsed_table.schema}_staging/metadata"

        catalog_params: dict[str, str] = {}
        if parsed_table.catalog:
            catalog_params["aws_data_catalog"] = parsed_table.catalog

        return dlt.destinations.athena(
            query_result_bucket=query_result_path,
            athena_work_group=source_params.get("workgroup", [None])[0],  # type: ignore
            credentials=credentials,
            destination_name=bucket,
            force_iceberg=True,
            **catalog_params,
        )

    def dlt_run_params(self, uri: str, table: str, **kwargs) -> dict:
        params = {
            "table_format": "iceberg",
            **super().dlt_run_params(uri, table, **kwargs),
        }
        # Athena stages through S3; pass the filesystem destination explicitly so it
        # uses the same bucket and AwsCredentials without process-global environment.
        bucket, credentials, _ = self._resolve(uri)
        params["staging"] = dlt.destinations.filesystem(
            bucket_url=bucket,
            credentials=credentials,
        )
        return params

    def post_load(self):
        pass
