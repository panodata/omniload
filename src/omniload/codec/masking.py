# ruff: noqa: S311, S324
import hashlib
import hmac
import math
import random
import re
import string
import sys
import uuid
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import MAX_EMAX, MAX_PREC, MIN_EMIN, Context, Decimal
from numbers import Integral
from typing import Any, Callable, Dict, Mapping, Optional, Tuple, Union

# Algorithms that draw a fresh value on every run, so one source value does not mask
# to a stable result across loads. Callers that compare a row against an earlier load
# of it (the `scd2` strategy) cannot use these, as every row reads as changed.
# `sequential` is absent: it is stable for a stable extraction order, and only drifts
# when that order does.
NON_DETERMINISTIC_ALGORITHMS = frozenset({"date_shift", "noise", "random", "uuid"})

# Algorithms that mask an interval: each hashes, replaces or tokenizes any value.
# The others read a number, a date or text, and would mask an interval's text or
# its digits; an interval passes them as it is, and an interval left as one fails
# the run, since it would load unmasked.
INTERVAL_ALGORITHMS = frozenset(
    {"fixed", "hash", "hmac", "md5", "redact", "sequential", "sha256", "stars", "uuid"}
)


# Python's default context rounds a decimal to 28 digits; this one keeps them all.
_EXACT = Context(prec=MAX_PREC, Emax=MAX_EMAX, Emin=MIN_EMIN)


@dataclass(frozen=True)
class MaskResult:
    """What a mask returns for a value that is not NULL.

    `data_type` is the dlt data type the result loads as, and `held_by` names the
    declared types that hold it as it is, so a column of one keeps its type.
    `keeps_dates` marks a mask that returns a date or a timestamp as one, and
    `keeps_empty` one that returns an empty value, such as `""` or `b""`, as it
    is, so the result has the value's own kind there.
    """

    data_type: str
    held_by: frozenset
    keeps_dates: bool = False
    keeps_empty: bool = False


# The result of each algorithm. It types a declared column (`masked_column_hints`)
# and an Arrow page that holds only NULL (`_fixed_output_type`), so the page loads
# beside the pages with values. `noise` and `random` are absent: they give a number,
# date or text back as one.
_TEXT_HELD_BY = frozenset({"text"})
_TEXT_RESULT = MaskResult("text", _TEXT_HELD_BY)
_TEXT_OR_EMPTY = MaskResult("text", _TEXT_HELD_BY, keeps_empty=True)
_INTEGER_RESULT = MaskResult(
    "bigint", frozenset({"bigint", "decimal", "double", "text", "wei"})
)
RESULT_DATA_TYPES: Dict[str, MaskResult] = {
    "credit_card": _TEXT_OR_EMPTY,
    # A date or timestamp is shifted as one, any other date value comes back as text.
    "date_shift": MaskResult(
        "text", frozenset({"date", "text", "timestamp"}), keeps_dates=True
    ),
    "email": _TEXT_OR_EMPTY,
    "first_letter": _TEXT_OR_EMPTY,
    "fixed": _TEXT_RESULT,
    "hash": _TEXT_RESULT,
    "hmac": _TEXT_RESULT,
    "md5": _TEXT_RESULT,
    "month_year": _TEXT_RESULT,
    "partial": _TEXT_OR_EMPTY,
    "phone": _TEXT_OR_EMPTY,
    "range": _TEXT_RESULT,
    "redact": _TEXT_RESULT,
    "round": _INTEGER_RESULT,
    "sequential": _INTEGER_RESULT,
    "sha256": _TEXT_RESULT,
    "ssn": _TEXT_OR_EMPTY,
    "stars": _TEXT_RESULT,
    "uuid": _TEXT_RESULT,
    "year_only": _INTEGER_RESULT,
}

# Column hints that qualify a data type, and mean nothing for another one.
_TYPE_MODIFIERS = frozenset({"precision", "scale", "timezone"})


class MaskingEngine:
    def __init__(self):
        self.token_cache: Dict[str, Union[str, int]] = {}
        self.sequential_counter = 0

    def parse_mask_config(self, config: str) -> Tuple[str, str, Optional[str]]:
        parts = config.split(":")
        if len(parts) == 2:
            return parts[0], parts[1], None
        elif len(parts) == 3:
            return parts[0], parts[1], parts[2]
        else:
            raise ValueError(
                f"Invalid mask configuration: {config}. "
                f"Expected format: 'column:algorithm[:param]'"
            )

    def get_masking_function(
        self, algorithm: str, param: Optional[str] = None
    ) -> Callable:
        algorithm = algorithm.lower()

        # Hash-based masking
        if algorithm in ("hash", "sha256"):
            return self._hash_sha256
        elif algorithm == "md5":
            return self._hash_md5
        elif algorithm == "hmac":
            return lambda x: self._hash_hmac(x, param or "default-key")

        # Format-preserving masking
        elif algorithm == "email":
            return self._mask_email
        elif algorithm == "phone":
            return self._mask_phone
        elif algorithm == "credit_card":
            return self._mask_credit_card
        elif algorithm == "ssn":
            return self._mask_ssn

        # Redaction strategies
        elif algorithm == "redact":
            return lambda x: "REDACTED"
        elif algorithm == "stars":
            return lambda x: "" if _is_empty(x) else "*" * len(str(x))
        elif algorithm == "fixed":
            return lambda x: param or "MASKED"
        elif algorithm == "random":
            return self._random_replace

        # Partial masking
        elif algorithm == "partial":
            chars = int(param) if param else 2
            return lambda x: self._partial_mask(x, chars)
        elif algorithm == "first_letter":
            return self._first_letter_mask

        # Tokenization
        elif algorithm == "uuid":
            return self._tokenize_uuid
        elif algorithm == "sequential":
            return self._tokenize_sequential

        # Numeric masking
        elif algorithm == "round":
            precision = int(param) if param else 10
            return lambda x: self._round_number(x, precision)
        elif algorithm == "range":
            bucket_size = int(param) if param else 100
            return lambda x: self._range_mask(x, bucket_size)
        elif algorithm == "noise":
            noise_level = float(param) if param else 0.1
            return lambda x: self._add_noise(x, noise_level)

        # Date masking
        elif algorithm == "date_shift":
            max_days = int(param) if param else 30
            return lambda x: self._date_shift(x, max_days)
        elif algorithm == "year_only":
            return self._year_only
        elif algorithm == "month_year":
            return self._month_year

        else:
            raise ValueError(f"Unknown masking algorithm: {algorithm}")

    # Hash functions
    def _hash_sha256(self, value: Any) -> Optional[str]:
        if value is None:
            return None
        return hashlib.sha256(str(value).encode()).hexdigest()

    def _hash_md5(self, value: Any) -> Optional[str]:
        if value is None:
            return None
        return hashlib.md5(str(value).encode()).hexdigest()

    def _hash_hmac(self, value: Any, key: str) -> Optional[str]:
        if value is None:
            return None
        return hmac.new(key.encode(), str(value).encode(), hashlib.sha256).hexdigest()

    # Format-preserving masks
    def _mask_email(self, value: Any) -> Any:
        if _is_empty(value):
            return value
        email_str = str(value)
        if "@" not in email_str:
            return self._partial_mask(email_str, 2)

        local, domain = email_str.split("@", 1)
        if len(local) <= 2:
            masked_local = "*" * len(local)
        else:
            masked_local = local[0] + "*" * (len(local) - 2) + local[-1]
        return f"{masked_local}@{domain}"

    def _mask_phone(self, value: Any) -> Any:
        if _is_empty(value):
            return value
        phone_str = re.sub(r"\D", "", str(value))
        if len(phone_str) < 10:
            return "*" * len(phone_str)

        # Keep country code and area code, mask the rest
        return phone_str[:3] + "-***-****"

    def _mask_credit_card(self, value: Any) -> Any:
        if _is_empty(value):
            return value
        cc_str = re.sub(r"\D", "", str(value))
        if len(cc_str) < 12:
            return "*" * len(cc_str)
        return "*" * (len(cc_str) - 4) + cc_str[-4:]

    def _mask_ssn(self, value: Any) -> Any:
        if _is_empty(value):
            return value
        ssn_str = re.sub(r"\D", "", str(value))
        if len(ssn_str) != 9:
            return "*" * len(ssn_str)
        return "***-**-" + ssn_str[-4:]

    # Partial masking
    def _partial_mask(self, value: Any, chars_to_show: int) -> Any:
        if _is_empty(value):
            return value
        val_str = str(value)
        if len(val_str) <= chars_to_show * 2:
            return "*" * len(val_str)
        return (
            val_str[:chars_to_show]
            + "*" * (len(val_str) - chars_to_show * 2)
            + val_str[-chars_to_show:]
        )

    def _first_letter_mask(self, value: Any) -> Any:
        if _is_empty(value):
            return value
        val_str = str(value)
        if len(val_str) <= 1:
            return val_str
        return val_str[0] + "*" * (len(val_str) - 1)

    # Random replacement
    def _random_replace(self, value: Any) -> Any:
        if value is None:
            return value

        if isinstance(value, Decimal):
            # Keep the column's scale and digit count; a long float-derived
            # decimal would be rejected by DECIMAL destinations.
            if not value.is_finite():
                return value
            _, digits, exponent = value.as_tuple()
            number = int("".join(map(str, digits)))
            limit = min(2 * number, 10 ** len(digits) - 1)
            masked = str(random.randint(0, limit))
            return Decimal((0, tuple(map(int, masked)), exponent))
        elif isinstance(value, datetime):
            # Shift by whole days and seconds, kept a datetime. If the shift
            # would leave the supported range, apply it in the other direction.
            shift = timedelta(
                days=random.randint(1, 365) * random.choice((-1, 1)),
                seconds=random.randint(1, 86_400) * random.choice((-1, 1)),
            )
            try:
                return value + shift
            except OverflowError:
                return value - shift
        elif isinstance(value, date):
            # Shift by whole days, kept a date. If the shift would leave the
            # supported range, apply it in the other direction.
            shift_days = random.randint(1, 365) * random.choice((-1, 1))
            try:
                return value + timedelta(days=shift_days)
            except OverflowError:
                return value - timedelta(days=shift_days)
        elif isinstance(value, (int, float)):
            # Generate random number in similar range
            if isinstance(value, int):
                magnitude = len(str(abs(value)))
                return random.randint(10 ** (magnitude - 1), 10**magnitude - 1)
            else:
                return random.uniform(0, abs(value) * 2)
        elif isinstance(value, str):
            # Generate random string of same length
            return "".join(
                random.choices(string.ascii_letters + string.digits, k=len(value))
            )
        # Any other value, such as a time, binary data or a JSON object, has no
        # random replacement of its kind; its text would load it unmasked.
        raise _NoReplacement(_kind_of(value))

    # Tokenization
    def _tokenize_uuid(self, value: Any) -> Optional[str]:
        if value is None:
            return None
        val_str = str(value)
        if val_str not in self.token_cache:
            self.token_cache[val_str] = str(uuid.uuid4())
        return str(self.token_cache[val_str])

    def _tokenize_sequential(self, value: Any) -> Optional[int]:
        if value is None:
            return None
        val_str = str(value)
        if val_str not in self.token_cache:
            self.sequential_counter += 1
            self.token_cache[val_str] = self.sequential_counter
        return int(self.token_cache[val_str])

    # Numeric masking
    def _as_number(self, value: Any, algorithm: str) -> float:
        """Read `value` as a number, or fail without printing the value."""
        number = None
        # Raised after the `except` block: dlt follows `__context__`, which an
        # error raised while handling another one would set to that one, whose
        # message can name the value.
        try:
            number = float(value)
        except (ValueError, TypeError):
            pass
        if number is None:
            raise ValueError(
                f"Cannot apply {algorithm!r} mask: the value is not a number "
                f"(got {type(value).__name__})"
            )
        return number

    def _as_exact_number(
        self, value: Any, algorithm: str
    ) -> Union[int, float, Decimal]:
        """Read `value` as `_as_number` does, but keep every digit of a whole
        number, a decimal or a text, which a float rounds to about 16.

        A number too large or too small for a float is still read as one. Written
        out, `1e999999999` would take all memory.
        """
        number = self._as_number(value, algorithm)
        if isinstance(value, float) or not number or not math.isfinite(number):
            return number
        if isinstance(value, Integral):
            return int(value)
        if isinstance(value, (str, Decimal)):
            return Decimal(value)
        return number

    def _round_number(self, value: Any, precision: int) -> Any:
        if _is_empty_string(value):
            return None
        if _loads_as_null(value):
            return value
        num = self._as_exact_number(value, "round")
        if isinstance(num, float):
            return round(num / precision) * precision
        # The same rounding, half to even, without a float.
        numerator, denominator = num.as_integer_ratio()
        step = denominator * precision
        quotient, remainder = divmod(numerator, step)
        distance = abs(2 * remainder) - abs(step)
        if distance > 0 or (distance == 0 and quotient % 2):
            quotient += 1
        return quotient * precision

    def _range_mask(self, value: Any, bucket_size: int) -> Any:
        if _is_empty_string(value):
            return None
        if _loads_as_null(value):
            return value
        num = self._as_exact_number(value, "range")
        if isinstance(num, float):
            lower = int(num // bucket_size) * bucket_size
        else:
            # `//` rounds integers down, as it does floats, but not a `Decimal`.
            numerator, denominator = num.as_integer_ratio()
            lower = numerator // (denominator * bucket_size) * bucket_size
        upper = lower + bucket_size
        return f"{lower}-{upper}"

    def _add_noise(self, value: Any, noise_level: float) -> Any:
        if _is_empty_string(value):
            return None
        if _loads_as_null(value):
            return value
        num = self._as_number(value, "noise")
        share = random.uniform(-noise_level, noise_level)
        if isinstance(value, Decimal) and math.isfinite(num):
            # As many decimals as the value has, so that a DECIMAL column holds them.
            scale = value if value.as_tuple().exponent < 0 else Decimal(1)
            noisy = _EXACT.quantize(_EXACT.fma(value, Decimal(share), value), scale)
            if noisy == value and value and share:
                # Rounded away, the noise would leave a small number as it was.
                last = Decimal((0, (1,), min(value.as_tuple().exponent, 0)))
                return _EXACT.add(value, last.copy_sign(Decimal(share)))
            return noisy
        result = num + share * abs(num)
        if isinstance(value, Integral):
            return int(result)
        return result

    # Date masking
    def _as_date(self, value: Any, algorithm: str) -> datetime:
        """Read `value` as a date, or fail without printing the value.

        An eight-digit integer or digit-only string reads as `%Y%m%d`, as a CSV
        reader may hand `19900515` over; other strings go to dateutil.
        """
        from dateutil import parser

        parsed = None
        # Raised after the `except` block, for the reason `_as_number` gives.
        try:
            if (
                isinstance(value, int)
                and not isinstance(value, bool)
                and 10_000_000 <= value <= 99_999_999
            ) or (isinstance(value, str) and len(value) == 8 and value.isdigit()):
                parsed = datetime.strptime(str(value), "%Y%m%d")
            elif isinstance(value, str):
                parsed = parser.parse(value)
            else:
                raise TypeError("not a date")
        except (ValueError, TypeError):
            pass
        if parsed is None:
            raise ValueError(
                f"Cannot apply {algorithm!r} mask: the value is not a date "
                f"(got {type(value).__name__})"
            )
        return parsed

    def _date_shift(self, value: Any, max_days: int) -> Any:
        if isinstance(value, (date, datetime)):
            shift_days = random.randint(-max_days, max_days)
            return value + timedelta(days=shift_days)

        if _is_empty_string(value):
            return None
        if _loads_as_null(value):
            return value

        dt = self._as_date(value, "date_shift")
        shift_days = random.randint(-max_days, max_days)
        # An out-of-range shift fails the run rather than loading the date in clear.
        result = dt + timedelta(days=shift_days)
        return result.strftime("%Y-%m-%d")

    def _year_only(self, value: Any) -> Any:
        if isinstance(value, (date, datetime)):
            return value.year

        if _is_empty_string(value):
            return None
        if _loads_as_null(value):
            return value

        return self._as_date(value, "year_only").year

    def _month_year(self, value: Any) -> Any:
        if isinstance(value, (date, datetime)):
            return f"{value.year}-{value.month:02d}"

        if _is_empty_string(value):
            return None
        if _loads_as_null(value):
            return value

        dt = self._as_date(value, "month_year")
        return f"{dt.year}-{dt.month:02d}"


def masked_column_hints(
    columns: Mapping[str, Any], mask_configs: list[str]
) -> Dict[str, Dict[str, Any]]:
    """New dlt hints for the masked columns whose declared type cannot hold the result.

    `columns` holds the column hints a resource declares. A declared type wins over
    the type of the data, so `year_only` on a `date` column would load 1990 as the date
    1970-01-01, that many seconds after the epoch. Text with a declared length
    loses the length, as a hash is longer than most. A column without a declared type
    needs no hint, since it takes the type of what the mask returns. A `fixed` value
    that dlt reads as the declared type, such as `1900-01-01` for a date, keeps it.
    """
    from dlt.common.data_types.type_helpers import coerce_value

    engine = MaskingEngine()
    algorithms = {}
    for config in mask_configs:
        column, algorithm, param = engine.parse_mask_config(config)
        algorithms[column] = (algorithm.lower(), param)

    hints = {}
    for column, (algorithm, param) in algorithms.items():
        declared = columns.get(column) or {}
        data_type = declared.get("data_type")
        if data_type is None or algorithm not in RESULT_DATA_TYPES:
            continue
        result = RESULT_DATA_TYPES[algorithm]
        result_type = result.data_type
        length = declared.get("precision") if data_type == "text" else None
        if algorithm == "fixed" and data_type != "binary":
            # Binary is left out: dlt would read the text as base64 for rows, and
            # Arrow would load its bytes.
            value = engine.get_masking_function(algorithm, param)(None)
            if data_type == "text":
                if length is None or len(value) <= length:
                    continue
            else:
                try:
                    coerce_value(data_type, "text", value)
                    continue
                except (ArithmeticError, TypeError, ValueError):
                    pass
        elif data_type in result.held_by:
            if length is None:
                continue
            # Only a `fixed` value is sure to fit a declared length: a hash is
            # longer than most text, and a `sequential` token grows with the
            # rows. The text column keeps its type without the length.
            result_type = data_type
        hints[column] = {
            **{k: v for k, v in declared.items() if k not in _TYPE_MODIFIERS},
            "data_type": result_type,
        }
    return hints


def non_deterministic_masks(mask_configs: list[str]) -> list[str]:
    """Those of `mask_configs` whose algorithm draws a fresh value on every run.

    Configurations that do not parse are skipped: `create_masking_mapper` reports them
    when it builds the filter, and this is only asked which of them are stable.
    """
    engine = MaskingEngine()
    unstable = []
    for config in mask_configs:
        try:
            _, algorithm, _ = engine.parse_mask_config(config)
        except ValueError:
            continue
        if algorithm.lower() in NON_DETERMINISTIC_ALGORITHMS:
            unstable.append(config)
    return unstable


def _is_empty(value: Any) -> bool:
    """Whether `value` is NULL or has no content, such as `""`, `b""` or `[]`.

    The masks that return text have nothing to hide there. A zero and `False` are
    false in Python as well, but they are values, and are masked like any other.
    """
    return value is None or (not value and hasattr(value, "__len__"))


def _is_empty_string(value: Any) -> bool:
    """Whether `value` is an empty string, which has nothing to hide.

    The numeric and date masks load it as NULL rather than failing the run.
    """
    return isinstance(value, str) and not value


def _loads_as_null(value: Any) -> bool:
    """Whether Arrow reads `value` as NULL when it builds a masked column.

    That is what `from_pandas=True` treats as missing: `None`, a float or
    `Decimal` NaN, and pandas' `NaT` and `NA`.
    """
    if value is None:
        return True
    if isinstance(value, float):
        return value != value
    if isinstance(value, Decimal):
        return value.is_nan()
    pandas = sys.modules.get("pandas")
    return pandas is not None and (value is pandas.NaT or value is pandas.NA)


def _temporal_kind(value: Any) -> Optional[type]:
    """The date or time class Arrow would infer for `value`, `None` for others."""
    for kind in (datetime, date, time, timedelta):
        if isinstance(value, kind):
            return kind
    return None


def _masked_column(
    pa: Any, name: str, column: Any, mask: Callable, emitted_type: Any
) -> Any:
    """Mask one Arrow column; `None` when it is kept as it is.

    The masked type follows from the column's type and the mask, not from which
    values a batch holds: dlt refuses to put batches of one resource together
    when their types differ. A column the mask returns as it was, holding a
    value, is kept as it is, so a value a mask does not apply to loads exactly as
    it would have unmasked, unless inference gives its kind one type whatever the
    values (see `_inferred_alike`). A column whose masked values all load as NULL
    takes `emitted_type`, the type this mask gave the column in an earlier item,
    or Arrow's `null` type before there is one, which dlt loads beside any type
    by dropping the column from that batch; `create_masking_mapper` types it
    instead when no other column would keep the batch's rows. Dates or times
    beside values of another kind are refused: Arrow would read the others as
    dates or times, or a datetime beside a date as a date. A value that loads as
    NULL, such as a NaN or `NaT`, is no kind.
    """
    values = column.to_pylist()
    try:
        results = [mask(value) for value in values]
    except _NoReplacement as refusal:
        raise _left_unmasked(name, refusal.kind) from None
    unchanged = all(result is value for result, value in zip(results, values))
    if (
        unchanged
        and not _inferred_alike(pa, column.type)
        and any(value is not None for value in values)
    ):
        return None
    if all(_loads_as_null(result) for result in results):
        if emitted_type is not None:
            return pa.nulls(len(values), emitted_type)
        return pa.nulls(len(values))
    kinds = {_temporal_kind(result) for result in results if not _loads_as_null(result)}
    if len(kinds) > 1:
        raise ValueError(
            f"Cannot mask column {name!r}: the mask returned dates or times "
            "beside values of another kind"
        )
    return _masked_array(pa, results, column.type)


def _inferred_alike(pa: Any, column_type: Any) -> bool:
    """Whether a column of `column_type` is built by inference even when unchanged.

    Inference builds integers as `int64` (`uint64` from a `uint64` column),
    floating-point values as `double` and text as `string`. Keeping a narrower or
    larger type of these kinds when a mask happens to return every value as it
    was would make the type depend on the values: `round:10` hands back the zeros
    of an `int32` column as the same objects, and the column's other batches as
    new ones.
    """
    if pa.types.is_dictionary(column_type):
        column_type = column_type.value_type
    return (
        pa.types.is_integer(column_type)
        or pa.types.is_floating(column_type)
        or pa.types.is_string(column_type)
        or pa.types.is_large_string(column_type)
        or pa.types.is_string_view(column_type)
    )


def _fixed_output_type(pa: Any, algorithm: str, source_type: Any) -> Any:
    """The type `algorithm` gives any value of `source_type`, else `None`.

    Read from `RESULT_DATA_TYPES`, as the declared column is. A date shifted as one
    builds as `date32`, which inference gives it, and a timestamp as its own type,
    which `_masked_array` keeps. Integers build as `uint64` from a `uint64` column,
    as `_masked_array` keeps that type, and as `int64` otherwise. A mask that
    returns an empty value as it is has no one type.
    """
    result = RESULT_DATA_TYPES.get(algorithm)
    if result is None or result.keeps_empty:
        return None
    if pa.types.is_dictionary(source_type):
        source_type = source_type.value_type
    if result.keeps_dates and pa.types.is_date(source_type):
        return pa.date32()
    if result.keeps_dates and pa.types.is_timestamp(source_type):
        return source_type
    if result.data_type == "bigint":
        return source_type if pa.types.is_uint64(source_type) else pa.int64()
    return pa.string()


def _source_kind(pa: Any, source_type: Any) -> Any:
    """The type values of `source_type` load as when a mask returns them as they were.

    That is the inferred type, decoded from a dictionary, for the kinds
    `_inferred_alike` names, and the column's own type for the others, which
    `_masked_column` keeps as it is, dictionary included. A mask that rebuilds
    one of those others can give it a type of its own, and a later batch of
    that type fails the run. A duration takes `string`, the interval text it
    loads as unmasked; the masks that apply to it are typed by
    `_fixed_output_type` before this is asked.
    """
    value_type = source_type
    if pa.types.is_dictionary(value_type):
        value_type = value_type.value_type
    if pa.types.is_duration(value_type):
        return pa.string()
    if not _inferred_alike(pa, source_type):
        return source_type
    if pa.types.is_dictionary(source_type):
        source_type = source_type.value_type
    if pa.types.is_uint64(source_type):
        return source_type
    if pa.types.is_integer(source_type):
        return pa.int64()
    if pa.types.is_floating(source_type):
        return pa.float64()
    return pa.string()


def _masked_array(pa: Any, values: list, original_type: Any) -> Any:
    """Build the Arrow array for a column's masked values.

    The type is inferred from what the masks return, and a NaN reads as NULL.
    Three cases use the column's own type, decoded from a dictionary, instead:
    integers from a `uint64` column, whose upper half `int64` cannot hold,
    timestamps, whose unit and time zone inference would not keep, and decimals,
    whose precision inference would take from the longest value of each batch.
    """
    own_type = original_type
    if pa.types.is_dictionary(own_type):
        own_type = own_type.value_type
    if pa.types.is_uint64(own_type) and all(
        _loads_as_null(value)
        or (isinstance(value, int) and not isinstance(value, bool))
        for value in values
    ):
        return pa.array(values, type=own_type, from_pandas=True)
    masked = pa.array(values, from_pandas=True)
    if any(
        same_kind(masked.type) and same_kind(own_type)
        for same_kind in (pa.types.is_timestamp, pa.types.is_decimal)
    ):
        return pa.array(values, type=own_type, from_pandas=True)
    return masked


class _NoReplacement(ValueError):
    """Raised by a mask for a value it has no replacement for, named by its kind."""

    def __init__(self, kind: str):
        super().__init__(f"the mask does not apply to {kind}")
        self.kind = kind


def _kind_of(value: Any) -> str:
    """The kind of `value` as a refusal names it, never the value itself."""
    if isinstance(value, time):
        return "a time"
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "binary data"
    return f"a value of type {type(value).__name__}"


def _left_unmasked(column: str, kind: str) -> ValueError:
    return ValueError(
        f"Cannot mask column {column!r}: the mask does not apply to {kind} "
        "and would load it unmasked"
    )


def _interval_left_unmasked(column: str) -> ValueError:
    # A mask that does not apply to a value returns it as it is. An interval is
    # then turned into loadable text after masking, so it would load in clear.
    return _left_unmasked(column, "an interval")


def _plain_intervals(mask: Callable) -> Callable:
    """`mask`, reading a `timedelta` subclass as a plain `timedelta` first.

    A driver's subclass prints its own text, as pyexasol's `ExaTimeDelta` prints
    Exasol's, where the same value read through Arrow reaches the mask as a plain
    `timedelta`; masked from one text, it hashes alike on either path. pandas'
    `Timedelta`, which carries nanoseconds, is masked as it is.
    """

    def masked(value: Any) -> Any:
        if isinstance(value, timedelta) and type(value) is not timedelta:
            pandas = sys.modules.get("pandas")
            if pandas is None or not isinstance(value, pandas.Timedelta):
                from omniload.codec.filter import _timedelta_ns

                value = timedelta(microseconds=_timedelta_ns(value) // 1_000)
        return mask(value)

    return masked


def _passing_intervals(mask: Callable) -> Callable:
    """`mask`, returning an interval as it is for the refusal below to catch."""
    return lambda value: value if isinstance(value, timedelta) else mask(value)


def _remembered(known: list, source_type: Any) -> Any:
    """The masked type remembered for `source_type`, else `None`."""
    for known_source, masked_type in known:
        if known_source.equals(source_type):
            return masked_type
    return None


def _remember(known: list, source_type: Any, masked_type: Any) -> None:
    for position, (known_source, _) in enumerate(known):
        if known_source.equals(source_type):
            known[position] = (known_source, masked_type)
            return
    known.append((source_type, masked_type))


def create_masking_mapper(
    mask_configs: list[str], engine: Optional[MaskingEngine] = None
) -> Callable:
    """A map that masks rows and Arrow items, one mapper per resource.

    Mappers given the same `engine` share its tokens, so `sequential` and `uuid`
    give a value the same token in every table of a run.
    """
    engine = engine or MaskingEngine()

    # Parse all configurations
    masks = {}
    algorithms = {}
    for config in mask_configs:
        column, algorithm, param = engine.parse_mask_config(config)
        mask = engine.get_masking_function(algorithm, param)
        if algorithm.lower() in INTERVAL_ALGORITHMS:
            mask = _plain_intervals(mask)
        else:
            mask = _passing_intervals(mask)
        masks[column] = mask
        algorithms[column] = algorithm.lower()

    # The type each mask gave a column of this resource, per column name as
    # (source type, masked type) pairs matched by type equality, so an all-NULL
    # column in a later item can take it too. A list rather than a dict key: a
    # Python-defined extension type need not be hashable, and a type's text can
    # name two unequal types alike.
    emitted: Dict[str, list] = {}

    def apply_masks(data: Any) -> Any:
        # Handle PyArrow tables and record batches
        try:
            import pyarrow as pa

            if isinstance(data, (pa.Table, pa.RecordBatch)):
                schema = data.schema
                targets = [column for column in masks if column in schema.names]
                if not targets:
                    return data

                # The masks read each column's own Python values, as dict rows
                # give them, in mask order. Only the masked columns are rebuilt;
                # the others keep their arrays, types and metadata.
                columns = list(data.columns)
                fields = list(schema)
                untyped = []
                for column in targets:
                    index = schema.get_field_index(column)
                    if index < 0:
                        raise ValueError(
                            f"Cannot mask column {column!r}: the data has more "
                            "than one column of that name"
                        )
                    source_type = columns[index].type
                    known = emitted.setdefault(column, [])
                    masked = _masked_column(
                        pa,
                        column,
                        columns[index],
                        masks[column],
                        _remembered(known, source_type),
                    )
                    result = columns[index] if masked is None else masked
                    value_type = result.type
                    if pa.types.is_dictionary(value_type):
                        value_type = value_type.value_type
                    if pa.types.is_duration(value_type):
                        raise _interval_left_unmasked(column)
                    if pa.types.is_null(result.type):
                        untyped.append((index, source_type))
                    else:
                        _remember(known, source_type, result.type)
                    if masked is None:
                        continue
                    columns[index] = masked
                    fields[index] = pa.field(
                        column, masked.type, metadata=fields[index].metadata
                    )

                # dlt drops a column typed `null`, and with it the rows of a
                # batch that has no other column. Such a batch keeps its rows
                # with the masked columns typed as the mask's output when that
                # is one type for any value, else as their source kind loads; a
                # later batch the mask types otherwise fails the run.
                if data.num_rows and all(
                    pa.types.is_null(field.type) for field in fields
                ):
                    for index, source_type in untyped:
                        name = fields[index].name
                        fallback = _fixed_output_type(
                            pa, algorithms[name], source_type
                        ) or _source_kind(pa, source_type)
                        columns[index] = pa.nulls(data.num_rows, fallback)
                        fields[index] = pa.field(
                            fields[index].name,
                            fallback,
                            metadata=fields[index].metadata,
                        )
                        _remember(emitted[name], source_type, fallback)

                # pandas metadata would describe the column types before masking.
                metadata = {
                    key: value
                    for key, value in (schema.metadata or {}).items()
                    if key != b"pandas"
                }
                return type(data).from_arrays(
                    columns, schema=pa.schema(fields, metadata=metadata or None)
                )
        except ImportError:
            pass

        # Handle dictionaries (original behavior)
        if isinstance(data, dict):
            for column, mask_func in masks.items():
                if column in data:
                    try:
                        masked = mask_func(data[column])
                    except _NoReplacement as refusal:
                        raise _left_unmasked(column, refusal.kind) from None
                    except Exception as e:
                        if isinstance(data[column], timedelta):
                            # Left in place, the interval would load unmasked.
                            raise _interval_left_unmasked(column) from e
                        # Left in place, the value would load in clear. Fail the
                        # run rather than exit successfully with unmasked data.
                        raise ValueError(
                            f"Failed to mask column {column!r}: {e}"
                        ) from e
                    if isinstance(masked, timedelta):
                        raise _interval_left_unmasked(column)
                    data[column] = masked
            return data

        # Return as-is if not a supported type
        return data

    return apply_masks
