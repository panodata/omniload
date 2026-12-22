"""Unit coverage for masking algorithms and edge cases."""

import sys
from datetime import datetime
from decimal import Decimal

import pyarrow as pa

from omniload.codec.masking import (
    MaskingEngine,
    _source_kind,
    create_masking_mapper,
    non_deterministic_masks,
)


def test_random_mask_passes_non_finite_decimals_through():
    engine = MaskingEngine()

    for value in (Decimal("NaN"), Decimal("Infinity"), Decimal("-Infinity")):
        assert engine._random_replace(value) is value


def test_random_mask_shifts_a_datetime_at_the_edge_backwards(monkeypatch):
    monkeypatch.setattr("omniload.codec.masking.random.randint", lambda a, b: 365)
    monkeypatch.setattr(
        "omniload.codec.masking.random.choice", lambda values: values[-1]
    )

    value = datetime.max
    result = MaskingEngine()._random_replace(value)

    assert isinstance(result, datetime)
    assert result < value


def test_random_mask_replaces_ints_floats_and_strings(
    monkeypatch,
):
    monkeypatch.setattr("omniload.codec.masking.random.randint", lambda a, b: b)
    monkeypatch.setattr("omniload.codec.masking.random.uniform", lambda a, b: b)
    monkeypatch.setattr(
        "omniload.codec.masking.random.choices", lambda alphabet, k: ["x"] * k
    )
    engine = MaskingEngine()

    assert engine._random_replace(123) == 999
    assert engine._random_replace(1.5) == 3.0
    assert engine._random_replace("secret") == "xxxxxx"


def test_non_deterministic_masks_skips_unparseable_configs():
    assert non_deterministic_masks(
        ["broken", "email:hash", "col:uuid", "col:random", "col:date_shift:3"]
    ) == ["col:uuid", "col:random", "col:date_shift:3"]


def test_source_kind_for_duration_is_interval_text():
    assert _source_kind(pa, pa.duration("s")) == pa.string()


def test_masking_mapper_still_masks_rows_without_pyarrow(monkeypatch):
    monkeypatch.setitem(sys.modules, "pyarrow", None)
    mapper = create_masking_mapper(["secret:redact"])

    assert mapper({"secret": "value"}) == {"secret": "REDACTED"}
