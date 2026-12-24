import inspect
from typing import Callable

from dlt.extract.incremental import Incremental, IncrementalResourceWrapper
from dlt.sources import DltResource, DltSource


def for_each(
    source: DltSource | DltResource, ex: Callable[[DltResource], None | DltResource]
):
    """
    Apply a function to each resource in a source.
    """
    if (
        hasattr(source, "selected_resources")
        and source.selected_resources
        and isinstance(source.selected_resources, dict)
    ):
        resource_names = list(source.selected_resources.keys())
        for res in resource_names:
            ex(source.resources[res])  # ty: ignore[missing-union-attribute]
    else:
        ex(source)  # ty: ignore[invalid-argument-type]


class TypeHintMap:
    """Apply inferred JSON type hints for array-like values in a resource item."""

    def __init__(self):
        """Track whether hints have already been applied for this mapper."""
        self.handled_typehints = False

    def type_hint_map(self, item):
        """Mark list and tuple columns as JSON on the current dlt source."""
        if self.handled_typehints:
            return item

        array_cols = []
        for col in item:
            if isinstance(item[col], (list, tuple)):
                array_cols.append(col)
        if array_cols:
            import dlt

            source = dlt.current.source()
            columns = [{"name": col, "data_type": "json"} for col in array_cols]
            for_each(
                source,
                lambda x: x.apply_hints(
                    columns=columns  # ty: ignore[invalid-argument-type]
                ),
            )

        self.handled_typehints = True
        return item


def loads_newest_rows_again(resource: DltResource) -> Incremental | None:
    """Return the incremental of a resource that turns off dlt's deduplication.

    dlt drops the rows at the last cursor value that it has seen in the run before. A
    report by date sets an empty primary key on its incremental to load them again,
    because the numbers of a day change while its date does not. The incremental is
    the default of a parameter, or an argument the resource was called with. A default
    left out of such a call is not found.
    """
    if resource.args_bound:
        candidates = list((resource.explicit_args or {}).values())
    elif callable(function := resource._pipe.gen):
        parameter = IncrementalResourceWrapper.get_incremental_arg(
            inspect.signature(function)
        )
        candidates = [parameter.default] if parameter is not None else []
    else:
        candidates = []
    for candidate in candidates:
        if isinstance(candidate, Incremental) and candidate.primary_key in ((), []):
            return candidate
    return None


def drop_seen_rows(
    resource: DltResource, incremental: Incremental, primary_key: list[str] | None
) -> None:
    """Turn dlt's deduplication at the last cursor value on for a resource.

    It compares rows as dlt does by default: by the primary key of the load, else by
    the one of the resource, else by the whole row.
    """
    incremental = incremental.copy()
    key = primary_key or (resource._hints or {}).get("primary_key")
    incremental.set_deduplication_key(key, from_hints=False)
    resource.apply_hints(incremental=incremental)
