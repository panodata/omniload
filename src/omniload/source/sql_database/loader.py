"""Table loading for the SQL source, on top of dlt's table loaders."""

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from operator import itemgetter
from typing import Any, Dict, Iterator, List, Sequence, Type

from dlt.common.configuration.container import Container
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.schema import TTableSchemaColumns
from dlt.sources.sql_database.helpers import (
    BaseTableLoader,
    TableLoader,
    get_table_loader_class,
)

from omniload.error import ValidationError


def loader_class(backend: str) -> Type[BaseTableLoader]:
    """The table loader of `backend`: dlt's, with a check added for `pyarrow`."""
    if backend == "pyarrow":
        return CheckedDecimalLoader
    return get_table_loader_class(backend)


def reflected_columns_loader(
    backend: str, reflected: TTableSchemaColumns
) -> Type[BaseTableLoader]:
    """The table loader of `backend`, reading the `reflected` columns by those hints.

    dlt hands a loader the hints of the resource, which describe the destination
    column. For a masked column that can be another type than the source's, and the
    loader builds the data before the mask sees it. Read by its reflected type, the
    mask gets the source's own values.
    """

    class ReflectedColumnsLoader(loader_class(backend)):  # ty: ignore[unsupported-base]
        def __init__(self, engine, backend, table, columns, **kwargs):
            super().__init__(engine, backend, table, {**columns, **reflected}, **kwargs)

    return ReflectedColumnsLoader


#: The power of ten where there is no digit before the decimal point.
NO_WHOLE_DIGIT = -1


def first_digit(value: Any) -> int:
    """The power of ten of a number's first digit. A zero has no whole digit."""
    try:
        number = Decimal(value)
    except (InvalidOperation, TypeError, ValueError):
        # Not a number. The conversion to Arrow says so, or it is a null.
        return NO_WHOLE_DIGIT
    return number.adjusted() if number else NO_WHOLE_DIGIT


@dataclass
class DecimalColumn:
    """A column of a query result that loads as an Arrow decimal."""

    index: int
    name: str
    arrow_type: Any

    def check(self, rows: Sequence[Any]) -> None:
        """Fail on a number with more digits before the point than the type has."""
        room = self.arrow_type.precision - self.arrow_type.scale
        digits = self._largest(rows) + 1
        if digits > room:
            raise ValidationError(
                f"Column '{self.name}' holds a number with {digits} digits before the "
                f"decimal point, and its type {self.arrow_type} has room for {room}. "
                "Load the column as text, with "
                f"'--sql-backend sqlalchemy --columns {self.name}:text', and with "
                "'--full-refresh' if the destination table exists."
            )

    def _largest(self, rows: Sequence[Any]) -> int:
        """The highest power of ten in the column.

        Every row passes here, so the loop over decimals runs without a Python call per
        value. `filter` drops nulls, and zeros, whose exponent says nothing.
        """
        value_of = itemgetter(self.index)
        try:
            return max(
                map(Decimal.adjusted, filter(None, map(value_of, rows))),
                default=NO_WHOLE_DIGIT,
            )
        except TypeError:
            # Another type, such as a text column loaded with `--columns name:decimal`.
            return max(map(first_digit, map(value_of, rows)), default=NO_WHOLE_DIGIT)


@dataclass
class CheckedResult:
    """A SQLAlchemy result that checks its decimal columns as dlt reads its rows."""

    result: Any
    columns: List[DecimalColumn]

    def keys(self) -> Any:
        """The names of the columns."""
        return self.result.keys()

    def partitions(self, size: int) -> Iterator[Sequence[Any]]:
        """The rows in portions of `size`, each checked before it is handed on."""
        for rows in self.result.partitions(size=size):
            for column in self.columns:
                column.check(rows)
            yield rows


class CheckedDecimalLoader(TableLoader):
    """dlt's loader of the `pyarrow` backend, failing on a number too large to load.

    dlt casts the values of a column to its decimal type when they do not fit it as they
    are. Arrow multiplies them to the scale of that type, and does not notice every
    overflow, so a large number could load as another one:
    https://github.com/apache/arrow/issues/56211
    """

    def _convert_result(
        self, result: Any, backend_kwargs: Dict[str, Any]
    ) -> Iterator[Any]:
        """Convert the rows to Arrow tables, checking the numbers on the way."""
        checked = CheckedResult(result, self._unbounded_decimals(list(result.keys())))
        yield from super()._convert_result(checked, backend_kwargs)

    def _unbounded_decimals(self, names: List[str]) -> List[DecimalColumn]:
        """The decimal columns that load as another type than they declare.

        One that loads as the type it declares needs no check: the database has seen to
        it that the numbers fit, and they keep their scale.
        """
        from dlt.common.libs.pyarrow import get_py_arrow_datatype

        caps = (
            Container().get(DestinationCapabilitiesContext)
            or DestinationCapabilitiesContext.generic_capabilities()
        )
        columns = []
        for index, name in enumerate(names):
            hint = self.columns.get(name, {})
            if hint.get("data_type") not in ("decimal", "wei"):
                continue
            arrow_type = get_py_arrow_datatype(hint, caps, "UTC")
            declared = self.table.c[name].type if name in self.table.c else None
            if (arrow_type.precision, arrow_type.scale) != (
                getattr(declared, "precision", None),
                getattr(declared, "scale", None),
            ):
                columns.append(DecimalColumn(index, name, arrow_type))
        return columns
