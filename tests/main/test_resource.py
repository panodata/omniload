"""Resource helpers apply hints and manage incremental deduplication."""

from types import SimpleNamespace
from typing import Any, cast

import dlt
from dlt.extract import Incremental

from omniload.core.resource import (
    TypeHintMap,
    drop_seen_rows,
    for_each,
    loads_newest_rows_again,
)


class _FakeResource:
    def __init__(self):
        self.applied = []

    def apply_hints(self, **kwargs):
        self.applied.append(kwargs)


class _FakeSource:
    def __init__(self, resource):
        self.resources = {"r": resource}
        self.selected_resources = {"r": True}


def test_type_hint_map_marks_array_columns_as_json_once(monkeypatch):
    resource = _FakeResource()
    source = _FakeSource(resource)
    monkeypatch.setattr(dlt.current, "source", lambda: source)
    mapper = TypeHintMap()
    item = {"tags": [1, 2], "pair": (3,), "name": "a"}

    assert mapper.type_hint_map(item) is item
    assert resource.applied == [
        {
            "columns": [
                {"name": "tags", "data_type": "json"},
                {"name": "pair", "data_type": "json"},
            ]
        }
    ]
    assert mapper.type_hint_map({"other": [4]}) == {"other": [4]}
    assert len(resource.applied) == 1


def test_type_hint_map_without_arrays_only_marks_itself_handled(monkeypatch):
    resource = _FakeResource()
    monkeypatch.setattr(dlt.current, "source", lambda: _FakeSource(resource))
    mapper = TypeHintMap()

    assert mapper.type_hint_map({"name": "a"}) == {"name": "a"}
    assert mapper.handled_typehints is True
    assert resource.applied == []


def test_for_each_applies_to_each_selected_resource(monkeypatch):
    seen = []
    resource = _FakeResource()
    source = cast(Any, _FakeSource(resource))

    for_each(source, seen.append)

    assert seen == [resource]
    assert for_each(cast(Any, SimpleNamespace()), seen.append) is None
    assert seen[-1] is not resource


def test_loads_newest_rows_again_finds_an_empty_primary_key_default():
    def rows(
        cursor=Incremental("cursor", primary_key=()),  # noqa: B008
    ):
        yield {}

    resource = cast(Any, SimpleNamespace(_pipe=SimpleNamespace(gen=rows)))

    incremental = loads_newest_rows_again(resource)

    assert incremental is not None
    assert incremental.primary_key == ()


def test_loads_newest_rows_again_ignores_other_resources():
    def keyed(
        cursor=Incremental("cursor", primary_key=("id",)),  # noqa: B008
    ):
        yield {}

    def plain():
        yield {}

    assert (
        loads_newest_rows_again(
            cast(Any, SimpleNamespace(_pipe=SimpleNamespace(gen=keyed)))
        )
        is None
    )
    assert (
        loads_newest_rows_again(
            cast(Any, SimpleNamespace(_pipe=SimpleNamespace(gen=plain)))
        )
        is None
    )
    assert (
        loads_newest_rows_again(
            cast(Any, SimpleNamespace(_pipe=SimpleNamespace(gen=None)))
        )
        is None
    )


def test_drop_seen_rows_copies_the_incremental_and_sets_its_key():
    class Resource:
        def __init__(self, hints):
            self._hints = hints
            self.applied: dict = {}

        def apply_hints(self, **kwargs):
            self.applied = kwargs

    cases = [
        ({}, None, None),
        ({"primary_key": ["resource_id"]}, None, ["resource_id"]),
        ({}, ["cli_id"], ["cli_id"]),
    ]
    for hints, primary_key, expected in cases:
        resource = Resource(hints)
        incremental = Incremental("cursor", primary_key=())
        drop_seen_rows(cast(Any, resource), incremental, primary_key)

        applied = resource.applied["incremental"]
        assert applied is not incremental
        assert incremental.primary_key == ()
        assert applied.primary_key == expected
