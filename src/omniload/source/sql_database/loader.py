"""Table loading for the SQL source, on top of dlt's table loaders."""

import math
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
from enum import Enum
from functools import cached_property
from operator import itemgetter
from typing import Any, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple, Type

import dlt
from dlt.common.configuration.container import Container
from dlt.common.data_types import coerce_value, py_type_to_sc_type
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.normalizers.json.helpers import normalize_identifier
from dlt.common.schema import Schema, TTableSchemaColumns
from dlt.common.schema.utils import autodetect_sc_type
from dlt.extract.items_transform import BaseItemTransform, ItemTransform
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

    #: Where a row holds the value: a position, or the key of a dictionary.
    index: Any
    name: str
    arrow_type: Any
    #: The backend that loads the column as text.
    text_backend: str = "sqlalchemy"

    @property
    def whole_digits(self) -> int:
        """How many digits the type has before the decimal point."""
        return self.arrow_type.precision - self.arrow_type.scale

    def fits(self, rows: Sequence[Any]) -> bool:
        """Whether Arrow converts the numbers of the column, or notices that it cannot."""
        return self.all_fit(map(itemgetter(self.index), rows))

    def all_fit(self, values: Iterable[Any]) -> bool:
        """Whether Arrow converts the values, or notices that it cannot.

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
        try:
            # Drops nulls, and zeros, which are the same number at any scale.
            deque(map(context.create_decimal, filter(None, values)), maxlen=0)
        except (DecimalException, TypeError, ValueError):
            # The last two are for a value that is no number.
            return False
        return True

    def loads_exactly(self, values: List[Any]) -> bool:
        """Whether Arrow converts the values to the same numbers, tried on Arrow itself."""
        import pyarrow as pa

        try:
            return pa.array(values, type=self.arrow_type).to_pylist() == values
        except (pa.ArrowException, OverflowError):
            return False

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


class ExactDecimalRows(ItemTransform[Any, Dict[str, Any]]):
    """A step for the rows of a resource, for numbers that Arrow would change.

    dlt writes rows to a Parquet file through Arrow, which changes the same numbers as in
    :class:`ExactDecimalLoader`. The step does nothing for another file format, or for Arrow
    tables. It sees the values that are loaded: it comes after the masks, and after the
    step of dlt that drops the rows outside an interval.
    """

    #: Between the incremental step of dlt, at 1, and its limit, at 1.1.
    placement_affinity = 1.05

    def __init__(self) -> None:
        # Not that of `ItemTransform`, which takes a function to call.
        BaseItemTransform.__init__(self)
        self._types: Dict[str, Optional[Any]] = {}
        self._first_types: Dict[str, str] = {}

    def __call__(self, item: Any, meta: Any = None) -> Any:
        """Return the page with its numbers written as their types need it, or fail."""
        rows = item if isinstance(item, list) else [item]
        if rows and isinstance(rows[0], dict) and self._loads_as_parquet:
            for name in rows[0]:
                self._fit(name, rows)
        return item

    def _fit(self, name: str, rows: List[Dict[str, Any]]) -> None:
        values = list(map(itemgetter(name), rows))
        data_type = self._data_type(name, values)
        # dlt converts a decimal to these types.
        if data_type in ("text", "double", "bool"):
            return
        is_decimal = data_type in ("decimal", "wei")
        # For any other type, such as an integer, it puts a decimal into a second column.
        if not is_decimal and Decimal not in set(map(type, values)):
            return
        if name not in self._types:
            self._types[name] = self._arrow_type(name, is_decimal)
        arrow_type = self._types[name]
        if arrow_type is None:
            return
        column = DecimalColumn(name, name, arrow_type)
        if column.all_fit(values):
            return
        numbers = [
            self._as_written_by_dlt(value)
            if is_decimal or type(value) is Decimal
            else None
            for value in values
        ]
        if column.all_fit(numbers):
            return
        # Refuses a number before Arrow gets it, which can crash on one like `1e-100000000`.
        fitted = [
            (row, number, column.fit(number))
            for row, number in zip(rows, numbers)
            if not column.all_fit([number])
        ]
        if column.loads_exactly([number for _, number, _ in fitted]):
            return
        for row, number, exact in fitted:
            # A number that loads exactly stays as it is written, which `scd2` compares.
            if not column.loads_exactly([number]):
                row[name] = exact

    def _data_type(self, name: str, values: List[Any]) -> Optional[str]:
        """The type that dlt gives the column: its own, or that of its first value."""
        if data_type := self._hint(name).get("data_type"):
            return data_type
        if name not in self._first_types:
            detections = self._target[0].settings.get("detections") or []
            for value in values:
                if isinstance(value, Enum):
                    value = value.value
                # dlt writes infinity and NaN as null.
                if (
                    value is None
                    or isinstance(value, float)
                    and not math.isfinite(value)
                ):
                    continue
                try:
                    self._first_types[name] = autodetect_sc_type(
                        detections, type(value), value
                    ) or py_type_to_sc_type(type(value))
                except TypeError:
                    # Such as a UUID, which dlt writes as text.
                    self._first_types[name] = "text"
                break
        return self._first_types.get(name)

    @staticmethod
    def _as_written_by_dlt(value: Any) -> Optional[Decimal]:
        """The number that dlt makes of a value in a decimal column, if it makes one.

        It converts floats, and texts that Arrow does not read, such as `1_000` or `0x10`.
        Any other text goes into a column of its own.
        """
        if isinstance(value, Enum):
            value = value.value
        if not isinstance(value, (str, int, float, Decimal)):
            return None
        try:
            number = coerce_value("decimal", py_type_to_sc_type(type(value)), value)
        except ValueError:
            return None
        return number if number.is_finite() else None

    def _hint(self, name: str) -> Any:
        schema, table = self._target
        # As dlt names the columns of rows, which depends on the age of the schema.
        column = normalize_identifier(schema, schema.naming, name)
        return table["columns"].get(column, {})

    def _arrow_type(self, name: str, is_decimal: bool) -> Optional[Any]:
        """The type of the decimals in the Parquet file, or None if they load as another."""
        from dlt.common.libs.pyarrow import get_py_arrow_datatype

        # The second one is how dlt names the column that it adds.
        column = name if is_decimal else f"{name}__v_decimal"
        hint: Any = {"data_type": "decimal", **self._hint(column)}
        if hint["data_type"] not in ("decimal", "wei"):
            return None
        return get_py_arrow_datatype(hint, self._capabilities, "UTC")

    @cached_property
    def _capabilities(self) -> DestinationCapabilitiesContext:
        return Container()[DestinationCapabilitiesContext]

    @cached_property
    def _target(self) -> Tuple[Schema, Any]:
        """The table as dlt is about to load it: as it is stored, with the hints of this run."""
        schema = dlt.current.source_schema().clone()
        # The resource that dlt extracts is a copy, with the hints given to the run.
        hints = dlt.current.resource().compute_table_schema()
        applied: Any = schema.update_table(hints)
        return schema, schema.tables[applied["name"]]

    @cached_property
    def _loads_as_parquet(self) -> bool:
        """Whether dlt picks Parquet for the table, by the rules of its normalizer."""
        caps = self._capabilities
        _, table = self._target
        preferred = caps.preferred_loader_file_format
        supported = caps.supported_loader_file_formats or []
        if caps.loader_file_format_selector is not None:
            preferred, supported = caps.loader_file_format_selector(
                preferred, list(supported), table_schema=table
            )
        requested = table.get("file_format")
        return (requested if requested in supported else preferred) == "parquet"
