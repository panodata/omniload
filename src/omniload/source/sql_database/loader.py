"""Table loading for the SQL source, on top of dlt's table loaders."""

import re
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


#: A number in a text, as Arrow reads it. Python's `Decimal` reads more, such as `1_000`.
NUMBER = re.compile(r"[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?", re.ASCII)


@dataclass
class DecimalColumn:
    """A column of a query result that loads as an Arrow decimal."""

    index: int
    name: str
    arrow_type: Any
    #: The backend that loads the column as text.
    text_backend: str = "sqlalchemy"

    @property
    def whole_digits(self) -> int:
        """How many digits the type has before the decimal point."""
        return self.arrow_type.precision - self.arrow_type.scale

    def fits(self, rows: Sequence[Any]) -> bool:
        """Whether Arrow converts the numbers of the column, or notices that it cannot.

        That goes for numbers with no more digits than the type has, no more of them
        before the decimal point, and fewer decimals than the type has digits. Every row
        passes here, so the loop runs without a Python call per value: a context signals
        a number that needs more than it has.
        """
        if self.whole_digits < 1:
            return False
        context = Context(
            prec=self.arrow_type.precision,
            Emax=self.whole_digits - 1,
            # The last decimal a context has is the one at `Emin - prec + 1`.
            Emin=0,
            traps=[InvalidOperation, Overflow, Rounded],
        )
        # Drops nulls, and zeros, which are the same number at any scale.
        values = filter(None, map(itemgetter(self.index), rows))
        try:
            deque(map(context.create_decimal, values), maxlen=0)
        except (DecimalException, TypeError, ValueError):
            # The last two are for a value that is no number.
            return False
        return True

    def fit(self, value: Any) -> Any:
        """The same number with as many decimals as the type has.

        Fails on one that cannot be written so. Only a decimal or a text is checked. Any
        other value is returned as it is, as is one that Arrow refuses for being no number.
        That includes a binary value, whose digits Arrow reads as well, and can lose.
        """
        if isinstance(value, str):
            is_number = NUMBER.fullmatch(value) is not None
        else:
            is_number = isinstance(value, Decimal) and value.is_finite()
        if not is_number:
            return value
        try:
            number = Decimal(value)
        except InvalidOperation:
            # An exponent that neither Python nor Arrow reads, such as in `1e` and 30 nines.
            return value
        context = Context(
            prec=self.arrow_type.precision, traps=[Inexact, InvalidOperation]
        )
        try:
            fitted = number.quantize(
                Decimal(1).scaleb(-self.arrow_type.scale), context=context
            )
        except DecimalException:
            raise ValidationError(self._refusal(number)) from None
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
            f"'--sql-backend {self.text_backend} --columns {self.name}:text', and with "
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

    Arrow does not notice every number that its decimal type cannot hold, and loads such a
    one as another number. It overflows when it parses more digits than the type stores,
    or multiplies a number to the scale of the type, and it drops more decimals than it has
    powers of ten for. Here, a number is written with the decimals of its type before the
    conversion if that drops only zeros, and refused otherwise.

    - https://github.com/apache/arrow/issues/50964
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
