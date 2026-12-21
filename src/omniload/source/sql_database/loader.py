"""Table loading for the SQL source, on top of dlt's table loaders."""

from collections import deque
from dataclasses import dataclass
from decimal import (
    Context,
    Decimal,
    DecimalException,
    Inexact,
    InvalidOperation,
    Overflow,
    Rounded,
)
from operator import itemgetter
from typing import Any, Dict, Iterator, List, Sequence, Tuple, Type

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
        return ExactDecimalLoader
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


@dataclass
class DecimalColumn:
    """A column of a query result that loads as an Arrow decimal."""

    index: int
    name: str
    arrow_type: Any

    @property
    def whole_digits(self) -> int:
        """How many digits the type has before the decimal point."""
        return self.arrow_type.precision - self.arrow_type.scale

    def fits(self, rows: Sequence[Any]) -> bool:
        """Whether Arrow converts the numbers of the column, or notices that it cannot.

        That goes for numbers with no more digits than the type has, in total and before
        the decimal point. Every row passes here, so the loop runs without a Python call
        per value: `plus` signals a number with more digits than its context has.
        """
        if self.whole_digits < 1:
            return False
        context = Context(
            prec=self.arrow_type.precision,
            Emax=self.whole_digits - 1,
            traps=[InvalidOperation, Overflow, Rounded],
        )
        values = filter(None, map(itemgetter(self.index), rows))
        try:
            deque(map(context.plus, values), maxlen=0)
        except (DecimalException, TypeError):
            # A `TypeError` is for another type, such as text loaded as a decimal.
            return False
        return True

    def fit(self, value: Any) -> Any:
        """The same number with no more decimals than the type has.

        Fails on one that cannot be written so. Only a decimal or a text can have too many
        digits for Arrow to notice, so any other value is returned as it is.
        """
        if not isinstance(value, (Decimal, str)):
            return value
        try:
            number = Decimal(value)
        except InvalidOperation:
            number = Decimal("NaN")
        if not number.is_finite():
            # The conversion to Arrow refuses it.
            return value
        context = Context(
            prec=self.arrow_type.precision, traps=[Inexact, InvalidOperation]
        )
        try:
            fitted = number.quantize(
                Decimal(1).scaleb(-self.arrow_type.scale), context=context
            )
        except DecimalException as exc:
            raise ValidationError(self._refusal(number)) from exc
        if len(number.as_tuple().digits) <= self.arrow_type.precision:
            return value
        return fitted if isinstance(value, Decimal) else f"{fitted:f}"

    def _refusal(self, number: Decimal) -> str:
        """Say why a number does not fit, and how to load it."""
        _, digits, exponent = number.as_tuple()
        text = "".join(map(str, digits)).rstrip("0")
        decimals = max(len(text) - len(digits) - int(exponent), 0)
        return (
            f"Column '{self.name}' holds a number with {max(number.adjusted() + 1, 0)} "
            f"digits before the decimal point and {decimals} after it, and its type "
            f"{self.arrow_type} has room for {self.whole_digits} and "
            f"{self.arrow_type.scale}. Load the column as text, with "
            f"'--sql-backend sqlalchemy --columns {self.name}:text', and with "
            "'--full-refresh' if the destination table exists."
        )


@dataclass
class FittedRow:
    """A row in the form that dlt reads: a SQLAlchemy row, by its values."""

    _data: Tuple[Any, ...]


@dataclass
class FittedResult:
    """A SQLAlchemy result whose decimals fit their types as dlt reads its rows."""

    result: Any
    columns: List[DecimalColumn]

    def keys(self) -> Any:
        """The names of the columns."""
        return self.result.keys()

    def partitions(self, size: int) -> Iterator[Sequence[Any]]:
        """The rows in portions of `size`, unchanged where all numbers fit."""
        for rows in self.result.partitions(size=size):
            columns = [column for column in self.columns if not column.fits(rows)]
            yield [self._fitted(row, columns) for row in rows] if columns else rows

    @staticmethod
    def _fitted(row: Any, columns: List[DecimalColumn]) -> FittedRow:
        values = list(row)
        for column in columns:
            values[column.index] = column.fit(values[column.index])
        return FittedRow(tuple(values))


class ExactDecimalLoader(TableLoader):
    """dlt's loader of the `pyarrow` backend, for numbers that Arrow would change.

    Arrow does not notice every overflow when it parses a number of more digits than its
    decimal type stores, or multiplies one to the scale of the type. Such a number could
    load as another one. Here it is shortened before the conversion where that drops only
    zeros, and refused otherwise.

    - https://github.com/apache/arrow/issues/55606
    - https://github.com/apache/arrow/issues/56211
    """

    def _convert_result(
        self, result: Any, backend_kwargs: Dict[str, Any]
    ) -> Iterator[Any]:
        """Convert the rows to Arrow tables, fitting the numbers on the way."""
        fitted = FittedResult(result, self._unbounded_decimals(list(result.keys())))
        yield from super()._convert_result(fitted, backend_kwargs)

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
