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


def load_boundary_rows(resource: DltResource) -> None:
    """Let a resource load the rows at its last cursor value again.

    dlt drops the rows at that value which it has seen in the run before, by primary
    key, or by the whole row if there is none. A row that changed since, such as the
    numbers of a day in a report by date, then keeps its old values. With a merge key
    alone, the unchanged rows are dropped and the merge deletes them.

    Only for a table that merges, because it would append these rows again otherwise.
    """
    function = resource._pipe.gen
    if not callable(function):
        return
    parameter = IncrementalResourceWrapper.get_incremental_arg(
        inspect.signature(function)
    )
    if parameter is None or not isinstance(parameter.default, Incremental):
        return
    # A copy, because the default can belong to a function at module level.
    incremental = parameter.default.copy()
    incremental.primary_key = ()
    resource.apply_hints(incremental=incremental)
