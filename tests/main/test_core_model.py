"""Core connector protocols and lazy registry."""

from typing import Any, cast

import pytest

from omniload.core.model import (
    DestinationProtocol,
    LazyRegistry,
    SourceProtocol,
)


def test_protocol_method_declarations_have_no_runtime_behavior():
    no_self = cast(Any, None)
    assert SourceProtocol.dlt_source(no_self, "uri", "table") is None
    assert SourceProtocol.handles_incrementality(no_self) is None
    assert DestinationProtocol.dlt_dest(no_self, "uri") is None
    assert DestinationProtocol.dlt_run_params(no_self, "uri", "table") is None
    assert DestinationProtocol.post_load(no_self) is None


def test_lazy_registry_loads_on_first_access_and_reports_missing_keys():
    registry = LazyRegistry({"a": "builtins:dict", "b": "builtins:list"})

    assert len(registry) == 2
    assert list(registry) == ["a", "b"]
    assert "a" in registry
    assert "missing" not in registry
    assert registry["a"] is dict
    assert registry._cache == {"a": dict}
    with pytest.raises(KeyError):
        registry["missing"]
