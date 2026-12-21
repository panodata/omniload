"""Table loading for the SQL source, on top of dlt's table loaders."""

from typing import Type

from dlt.common.schema import TTableSchemaColumns
from dlt.sources.sql_database.helpers import BaseTableLoader, get_table_loader_class


def reflected_columns_loader(
    backend: str, reflected: TTableSchemaColumns
) -> Type[BaseTableLoader]:
    """The table loader of `backend`, reading the `reflected` columns by those hints.

    dlt hands a loader the hints of the resource, which describe the destination
    column. For a masked column that can be another type than the source's, and the
    loader builds the data before the mask sees it. Read by its reflected type, the
    mask gets the source's own values.
    """

    class ReflectedColumnsLoader(get_table_loader_class(backend)):  # ty: ignore[unsupported-base]
        def __init__(self, engine, backend, table, columns, **kwargs):
            super().__init__(engine, backend, table, {**columns, **reflected}, **kwargs)

    return ReflectedColumnsLoader
