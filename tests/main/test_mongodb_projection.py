"""Regression tests for MongoDB projection handling.

`CollectionLoader._projection_op` must merge every component of the incremental
primary key into an inclusion projection, and remove every component from an
exclusion projection. It previously inserted a literal field named `m` holding a
nested dict, which is not a valid MongoDB projection, and it only knew how to
handle single-string primary keys.
"""

import copy
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock

import pytest

from omniload.source.mongodb.helpers import CollectionLoader


def make_loader(primary_key, cursor_path="updated_at"):
    """Build a loader around a fake incremental object, without a MongoDB server."""
    incremental = SimpleNamespace(
        cursor_path=cursor_path,
        last_value="2024-01-01T00:00:00Z",
        end_value=None,
        last_value_func=max,
        row_order="asc",
        primary_key=primary_key,
    )
    return CollectionLoader(
        cast(Any, None), cast(Any, None), 10, cast(Any, incremental)
    )


def test_inclusion_projection_adds_single_string_primary_key():
    loader = make_loader("id")

    assert loader._projection_op({"name": 1, "age": 1}) == {
        "name": 1,
        "age": 1,
        "updated_at": 1,
        "id": 1,
    }


def test_inclusion_projection_adds_composite_primary_key():
    loader = make_loader(("tenant_id", "id"))

    assert loader._projection_op({"name": 1}) == {
        "name": 1,
        "updated_at": 1,
        "tenant_id": 1,
        "id": 1,
    }


def test_inclusion_projection_accepts_field_lists():
    loader = make_loader("id")

    assert loader._projection_op(["name", "age"]) == {
        "name": 1,
        "age": 1,
        "updated_at": 1,
        "id": 1,
    }


def test_inclusion_projection_without_primary_key():
    loader = make_loader(None)

    assert loader._projection_op({"name": 1}) == {
        "name": 1,
        "updated_at": 1,
    }


def test_inclusion_projection_does_not_add_a_parent_of_an_existing_path():
    loader = make_loader("_id")

    assert loader._projection_op({"_id.n": 1, "updated_at": 1}) == {
        "_id.n": 1,
        "updated_at": 1,
    }


def test_inclusion_projection_skips_a_field_covered_by_a_parent_path():
    loader = make_loader("id", cursor_path="nested.updated_at")

    assert loader._projection_op({"nested": 1, "id": 1}) == {
        "nested": 1,
        "id": 1,
    }


@pytest.mark.parametrize(
    "projection, expected",
    [
        ({"nested": {"keep": 1}}, {"nested": {"keep": 1}, "nested.updated_at": 1}),
        (
            {"nested": {"nm": "$name"}},
            {"nested": {"nm": "$name"}, "nested.updated_at": 1},
        ),
        # MongoDB refuses a path that is named twice.
        ({"nested": {"updated_at": 1}}, {"nested": {"updated_at": 1}}),
        (
            {"nested": {"keep": 1}, "nested.updated_at": "$changed"},
            {"nested": {"keep": 1}, "nested.updated_at": "$changed"},
        ),
        # An expression sets the whole field, so nothing can be added to it.
        ({"nested": {"$first": "$list"}}, {"nested": {"$first": "$list"}}),
    ],
)
def test_inclusion_projection_adds_the_cursor_beside_a_nested_projection(
    projection, expected
):
    loader = make_loader("id", cursor_path="nested.updated_at")

    assert loader._projection_op(projection) == {**expected, "id": 1}


@pytest.mark.parametrize(
    "projection, expected",
    [
        ({"a": {"b": {"keep": 1}}}, {"a": {"b": {"keep": 1}}, "a.b.updated_at": 1}),
        ({"a": {"b": 1}}, {"a": {"b": 1}}),
        ({"a": {"keep": 1}, "a.b": 1}, {"a": {"keep": 1}, "a.b": 1}),
    ],
)
def test_inclusion_projection_adds_a_deeply_nested_cursor(projection, expected):
    loader = make_loader("id", cursor_path="a.b.updated_at")

    assert loader._projection_op({**projection, "id": 1}) == {**expected, "id": 1}


@pytest.mark.parametrize(
    "projection, expected",
    [
        ({"_id": 1, "nested": {"secret": 0}}, {"nested": {"secret": 0}}),
        ({"_id": True, "password": 0}, {"password": 0}),
        ({"_id": 1, "nested": {"updated_at": 0}}, {}),
        # Without an exclusion, `_id` makes it an inclusion projection.
        ({"_id": 1}, {"_id": 1, "nested.updated_at": 1}),
        (
            {"_id": 1, "tags": {"$slice": 0}},
            {"_id": 1, "tags": {"$slice": 0}, "nested.updated_at": 1},
        ),
    ],
)
def test_id_can_be_included_in_an_exclusion_projection(projection, expected):
    loader = make_loader("_id", cursor_path="nested.updated_at")

    assert loader._projection_op(projection) == expected


def test_projection_expressions_are_not_treated_as_exclusions():
    loader = make_loader("_id")

    assert loader._projection_op({"nm": "$name", "updated_at": "$updated_at"}) == {
        "nm": "$name",
        "updated_at": "$updated_at",
        "_id": 1,
    }


def test_slice_projection_is_not_treated_as_inclusion():
    loader = make_loader("_id")

    assert loader._projection_op({"comments": {"$slice": 2}}) == {
        "comments": {"$slice": 2}
    }


def test_meta_projection_is_not_treated_as_inclusion():
    loader = make_loader("_id")

    assert loader._projection_op({"score": {"$meta": "textScore"}}) == {
        "score": {"$meta": "textScore"}
    }


def test_meta_projection_with_exclusion_is_not_treated_as_inclusion():
    loader = make_loader("_id")

    assert loader._projection_op({"score": {"$meta": "textScore"}, "other": 0}) == {
        "score": {"$meta": "textScore"},
        "other": 0,
    }


def test_nested_exclusion_projection_is_not_treated_as_inclusion():
    loader = make_loader("_id")

    assert loader._projection_op({"nested": {"secret": 0}}) == {"nested": {"secret": 0}}


def test_exclusion_projection_removes_cursor_and_primary_key_and_warns():
    loader = make_loader("id")

    with mock.patch("dlt.common.logger.warn") as warn:
        projection = loader._projection_op({"password": 0, "updated_at": 0, "id": 0})

    assert projection == {"password": 0}
    assert warn.call_count == 2
    assert "updated_at" in warn.call_args_list[0].args[0]
    assert "id" in warn.call_args_list[1].args[0]


def test_exclusion_projection_removes_an_ancestor_of_the_cursor():
    loader = make_loader("id", cursor_path="nested.updated_at")

    with mock.patch("dlt.common.logger.warn") as warn:
        projection = loader._projection_op({"password": 0, "nested": 0})

    assert projection == {"password": 0}
    assert warn.call_count == 1
    assert "nested.updated_at" in warn.call_args.args[0]
    assert "nested" in warn.call_args.args[0]


@pytest.mark.parametrize(
    "projection, expected",
    [
        ({"nested": {"updated_at": 0}}, {}),
        ({"nested": {"updated_at": False}}, {}),
        (
            {"nested": {"updated_at": 0, "secret": 0}, "password": 0},
            {"nested": {"secret": 0}, "password": 0},
        ),
        (
            {"nested": {"updated_at": 0, "items": {"$slice": 1}}},
            {"nested": {"items": {"$slice": 1}}},
        ),
    ],
)
def test_exclusion_projection_removes_a_nested_cursor(projection, expected):
    original = copy.deepcopy(projection)
    loader = make_loader("id", cursor_path="nested.updated_at")

    with mock.patch("dlt.common.logger.warn") as warn:
        assert loader._projection_op(projection) == expected

    warn.assert_called_once_with(
        "Cursor `nested.updated_at` was removed from exclusion projection"
    )
    # The caller's projection stays as it was.
    assert projection == original


@pytest.mark.parametrize(
    "projection, expected",
    [
        ({"a": {"b": {"updated_at": 0, "secret": 0}}}, {"a": {"b": {"secret": 0}}}),
        ({"a": {"b": {"updated_at": 0}, "secret": 0}}, {"a": {"secret": 0}}),
        ({"a": {"b": 0}}, {}),
        ({"a.b": {"updated_at": 0}}, {}),
        ({"a": {"b.updated_at": 0}}, {}),
        # A path that only starts with the same letters is another field.
        ({"a": {"b": {"updated": 0}}}, {"a": {"b": {"updated": 0}}}),
    ],
)
def test_exclusion_projection_removes_a_deeply_nested_cursor(projection, expected):
    loader = make_loader("id", cursor_path="a.b.updated_at")

    assert loader._projection_op(projection) == expected


@pytest.mark.parametrize("projection", [{"_id": {"n": 0}}, {"_id.n": 0}])
def test_exclusion_projection_keeps_a_document_primary_key_whole(projection):
    loader = make_loader("_id")

    with mock.patch("dlt.common.logger.warn") as warn:
        assert loader._projection_op({**projection, "password": 0}) == {"password": 0}

    warn.assert_called_once_with(
        "Primary key `_id` `_id.n` was removed from exclusion projection"
    )


def test_exclusion_projection_keeps_an_empty_slice_of_a_key():
    loader = make_loader("tags")

    assert loader._projection_op({"tags": {"$slice": 0}}) == {"tags": {"$slice": 0}}


def test_exclusion_projection_removes_composite_primary_key():
    loader = make_loader(("tenant_id", "id"))

    with mock.patch("dlt.common.logger.warn") as warn:
        projection = loader._projection_op({"tenant_id": 0, "id": 0, "password": 0})

    assert projection == {"password": 0}
    assert warn.call_count == 2


def test_exclusion_projection_only_warns_for_explicitly_excluded_keys():
    loader = make_loader(("tenant_id", "id"))

    with mock.patch("dlt.common.logger.warn") as warn:
        projection = loader._projection_op({"tenant_id": 0, "password": 0})

    assert projection == {"password": 0}
    warn.assert_called_once()
    assert "tenant_id" in warn.call_args.args[0]


def test_projection_never_contains_a_literal_m_field():
    inclusion = make_loader("id")._projection_op({"name": 1})
    exclusion = make_loader("id")._projection_op({"password": 0})

    assert inclusion is not None
    assert exclusion is not None
    assert "m" not in inclusion
    assert "m" not in exclusion
