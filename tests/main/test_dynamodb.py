from types import SimpleNamespace
from unittest import mock

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from dlt.common.configuration.specs import AwsCredentials

from omniload.source.dynamodb import adapter
from omniload.source.dynamodb.adapter import dynamodb, parseSchema

COMPOSITE_KEY_SCHEMA = [
    {"AttributeName": "id", "KeyType": "HASH"},
    {"AttributeName": "ts", "KeyType": "RANGE"},
]

CREDENTIALS = AwsCredentials(
    aws_access_key_id="test-access-key",
    aws_secret_access_key="test-secret-key",  # noqa: S106 - fake credential
    region_name="us-east-1",
    endpoint_url="http://localhost:8000",
)


def make_table(name="events", key_schema=None):
    table = mock.MagicMock()
    table.name = name
    table.key_schema = COMPOSITE_KEY_SCHEMA if key_schema is None else key_schema
    return table


def build_source(monkeypatch, table):
    session = mock.MagicMock()
    session.return_value.resource.return_value.Table.return_value = table
    monkeypatch.setattr(adapter.boto3, "Session", session)
    return dynamodb("events", CREDENTIALS)


def test_parse_schema_reads_hash_and_range_keys():
    table = SimpleNamespace(name="events", key_schema=COMPOSITE_KEY_SCHEMA)

    schema = parseSchema(table)

    assert schema.primary_key == "id"
    assert schema.sort_key == "ts"


def test_composite_key_source_uses_hash_and_range_keys(monkeypatch):
    table = make_table()

    source = build_source(monkeypatch, table)

    resource = source.resources["dynamodb_table"]
    assert resource._hints["primary_key"] == ["id", "ts"]
    columns = resource.compute_table_schema()["columns"]
    assert columns["id"]["primary_key"] is True
    assert columns["ts"]["primary_key"] is True


def test_source_creation_loads_the_table_once(monkeypatch):
    table = make_table()

    build_source(monkeypatch, table)

    table.load.assert_called_once_with()


def test_client_error_from_load_becomes_value_error(monkeypatch):
    table = make_table()
    error = ClientError(
        {
            "Error": {
                "Code": "ResourceNotFoundException",
                "Message": "Requested resource not found",
            }
        },
        "DescribeTable",
    )
    table.load.side_effect = error

    with pytest.raises(
        ValueError, match=r"Unable to access DynamoDB table 'events'"
    ) as exc_info:
        build_source(monkeypatch, table)

    assert "Requested resource not found" in str(exc_info.value)
    assert exc_info.value.__cause__ is error


def test_connection_error_message_is_included(monkeypatch):
    table = make_table()
    error = EndpointConnectionError(endpoint_url="http://localhost:8000")
    table.load.side_effect = error

    with pytest.raises(
        ValueError, match=r"Unable to access DynamoDB table 'events'"
    ) as exc_info:
        build_source(monkeypatch, table)

    assert 'Could not connect to the endpoint URL: "http://localhost:8000"' in str(
        exc_info.value
    )
    assert exc_info.value.__cause__ is error


def test_unexpected_load_errors_are_not_wrapped(monkeypatch):
    table = make_table()
    table.load.side_effect = RuntimeError("unexpected failure")

    with pytest.raises(RuntimeError, match="unexpected failure"):
        build_source(monkeypatch, table)
