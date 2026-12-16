from dataclasses import dataclass
from typing import Any, List, Optional, Union

import boto3
import dlt
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import BotoCoreError, ClientError
from dlt.common.configuration.specs import AwsCredentials

PAGINATION_KEY = "LastEvaluatedKey"
FILTER_KEY = "FilterExpression"
DATA_KEY = "Items"


@dataclass
class TableSchema:
    primary_key: Optional[str]
    sort_key: Optional[str]


def parseSchema(table) -> TableSchema:
    schema = TableSchema(None, None)
    for key in table.key_schema:
        match key["KeyType"]:
            case "HASH":
                schema.primary_key = key["AttributeName"]
            case "RANGE":
                schema.sort_key = key["AttributeName"]

    if schema.primary_key is None:
        raise ValueError(f"Table {table.name} has no primary key!")

    return schema


def build_primary_key(schema: TableSchema) -> Union[str, List[str]]:
    """Build the dlt primary key from the table's hash and optional range key."""
    if schema.primary_key is None:
        raise ValueError("Table schema has no primary key!")

    if schema.sort_key is not None:
        return [schema.primary_key, schema.sort_key]
    return schema.primary_key


def validate_table(table, table_name: str) -> None:
    """Load the table so missing or inaccessible tables fail during source creation."""
    try:
        table.load()
    except (ClientError, BotoCoreError) as error:
        raise ValueError(
            f"Unable to access DynamoDB table {table_name!r}. "
            "Verify that it exists and that the credentials allow describing it."
        ) from error


@dlt.source
def dynamodb(
    table_name: str,
    credentials: AwsCredentials,
    incremental: Optional[dlt.sources.incremental[Any]] = None,
):
    sesh = boto3.Session(
        aws_access_key_id=credentials.aws_access_key_id,
        aws_secret_access_key=credentials.aws_secret_access_key,
        region_name=credentials.region_name,
    )
    db = sesh.resource("dynamodb", endpoint_url=credentials.endpoint_url)
    table = db.Table(table_name)
    validate_table(table, table_name)
    schema = parseSchema(table)
    resource = dlt.resource(  # ty: ignore[no-matching-overload]
        dynamodb_table,
        primary_key=build_primary_key(schema),
    )

    yield resource(table, incremental)


def dynamodb_table(
    table,
    incremental: Optional[dlt.sources.incremental[Any]] = None,
):
    args = build_scan_args(incremental)
    scan = table.scan(**args)
    while True:
        yield from scan[DATA_KEY]
        if PAGINATION_KEY not in scan:
            break
        scan = table.scan(ExclusiveStartKey=scan[PAGINATION_KEY], **args)


def build_scan_args(
    incremental: Optional[dlt.sources.incremental[Any]] = None,
):
    scan_args = {}

    if incremental is None:
        return scan_args

    if incremental.last_value:
        criteria = Attr(incremental.cursor_path).gte(incremental.last_value)
        if incremental.end_value:
            criteria = Attr(incremental.cursor_path).between(
                incremental.last_value, incremental.end_value
            )
        scan_args[FILTER_KEY] = criteria

    return scan_args
