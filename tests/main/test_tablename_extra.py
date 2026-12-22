"""Additional table-name parsing edge cases."""

import pytest

from omniload.core.tablename import (
    TableName,
    _is_whole_backtick_path,
    prefix_split,
    three_level,
    uri_with_database,
)
from omniload.error import ValidationError


def test_prefix_split_handles_quoted_first_components_and_escaped_quotes():
    capability = prefix_split("mongodb", ("database", "collection"))

    assert capability.parse('"my.db".events') == TableName(None, "my.db", "events")
    assert capability.parse('"a""b".events') == TableName(None, 'a"b', "events")
    assert capability.parse("`my.db`.events") == TableName(None, "my.db", "events")
    assert capability.parse("[my.db].events") == TableName(None, "my.db", "events")


def test_prefix_split_rejects_an_unterminated_quoted_first_component():
    capability = prefix_split("mongodb", ("database", "collection"))

    with pytest.raises(ValidationError, match="Unterminated"):
        capability.parse('"my.db.events')


def test_prefix_split_without_a_dot_returns_one_component():
    with pytest.raises(ValidationError, match="must be in the format"):
        prefix_split("mongodb", ("database", "collection")).parse("events")


def test_whole_backtick_path_with_an_escaped_backtick_is_still_rejected():
    assert _is_whole_backtick_path("`a``b.c`") is True

    with pytest.raises(ValidationError, match="Quote each component separately"):
        three_level("bigquery", schema_label="dataset").parse("`a``b.c`")


def test_whole_backtick_path_without_a_closing_backtick_is_not_a_whole_path():
    assert _is_whole_backtick_path("`a.b") is False

    with pytest.raises(ValidationError, match="Unterminated"):
        three_level("bigquery", schema_label="dataset").parse("`a.b")


@pytest.mark.parametrize("uri", ["relative/path", "sqlite:///app.db"])
def test_uri_with_database_requires_a_network_uri(uri):
    with pytest.raises(ValidationError, match="Cannot select database"):
        uri_with_database(uri, "new")
