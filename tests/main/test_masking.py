import hashlib
import math
import random
import sqlite3
import sys
import unittest
from contextlib import closing
from datetime import date, datetime, time, timezone
from decimal import Decimal
from types import ModuleType

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet
import pytest
from dlt.common.schema import TTableSchemaColumns
from dlt.pipeline.exceptions import PipelineStepFailed

from omniload import run_ingest
from omniload.codec.hint import apply_athena_hints
from omniload.codec.masking import (
    RESULT_DATA_TYPES,
    MaskingEngine,
    create_masking_mapper,
    masked_column_hints,
)
from omniload.core.router import SqlSourceRouter
from omniload.source.sql_database.loader import reflected_columns_loader
from tests.util import invoke_ingest_command


class TestMaskingEngine(unittest.TestCase):
    def setUp(self):
        self.engine = MaskingEngine()
        # Set seed for reproducible tests
        random.seed(42)

    def test_parse_mask_config(self):
        # Test basic config
        col, algo, param = self.engine.parse_mask_config("email:hash")
        self.assertEqual(col, "email")
        self.assertEqual(algo, "hash")
        self.assertIsNone(param)

        # Test config with parameter
        col, algo, param = self.engine.parse_mask_config("age:round:10")
        self.assertEqual(col, "age")
        self.assertEqual(algo, "round")
        self.assertEqual(param, "10")

        # Test invalid config
        with self.assertRaises(ValueError):
            self.engine.parse_mask_config("invalid")

    def test_hash_sha256(self):
        result = self.engine._hash_sha256("test@example.com")
        self.assertEqual(
            result, "973dfe463ec85785f5f95af5ba3906eedb2d931c24e69824a89ea65dba4e813b"
        )

        # Test consistency
        result2 = self.engine._hash_sha256("test@example.com")
        self.assertEqual(result, result2)

        # Test None handling
        self.assertIsNone(self.engine._hash_sha256(None))

    def test_hash_md5(self):
        result = self.engine._hash_md5("test@example.com")
        self.assertEqual(result, "55502f40dc8b7c769880b10874abc9d0")

        # Test None handling
        self.assertIsNone(self.engine._hash_md5(None))

    def test_hash_hmac(self):
        result = self.engine._hash_hmac("test@example.com", "secret-key")
        # HMAC should produce consistent results with same key
        result2 = self.engine._hash_hmac("test@example.com", "secret-key")
        self.assertEqual(result, result2)

        # Different keys should produce different results
        result3 = self.engine._hash_hmac("test@example.com", "different-key")
        self.assertNotEqual(result, result3)

    def test_mask_email(self):
        result = self.engine._mask_email("john.doe@example.com")
        self.assertTrue(result.endswith("@example.com"))
        self.assertTrue("*" in result)

        # Test short email
        result = self.engine._mask_email("ab@test.com")
        self.assertEqual(result, "**@test.com")

        # Test invalid email (no @)
        result = self.engine._mask_email("notanemail")
        self.assertTrue("*" in result)

        # Test None handling
        self.assertIsNone(self.engine._mask_email(None))

    def test_mask_phone(self):
        result = self.engine._mask_phone("555-123-4567")
        self.assertEqual(result, "555-***-****")

        result = self.engine._mask_phone("+1-555-123-4567")
        self.assertTrue("***" in result)

        result = self.engine._mask_phone("12345")
        self.assertEqual(result, "*****")

        self.assertIsNone(self.engine._mask_phone(None))

    def test_mask_credit_card(self):
        result = self.engine._mask_credit_card("4111-1111-1111-1111")
        self.assertEqual(result, "************1111")

        result = self.engine._mask_credit_card("4111111111111111")
        self.assertEqual(result, "************1111")

        result = self.engine._mask_credit_card("1234")
        self.assertEqual(result, "****")

        self.assertIsNone(self.engine._mask_credit_card(None))

    def test_mask_ssn(self):
        result = self.engine._mask_ssn("123-45-6789")
        self.assertEqual(result, "***-**-6789")

        result = self.engine._mask_ssn("123456789")
        self.assertEqual(result, "***-**-6789")

        result = self.engine._mask_ssn("12345")
        self.assertEqual(result, "*****")

        self.assertIsNone(self.engine._mask_ssn(None))

    def test_partial_mask(self):
        result = self.engine._partial_mask("Jonathan", 2)
        self.assertEqual(result, "Jo****an")

        result = self.engine._partial_mask("test", 1)
        self.assertEqual(result, "t**t")

        result = self.engine._partial_mask("ab", 2)
        self.assertEqual(result, "**")

        self.assertIsNone(self.engine._partial_mask(None, 2))

    def test_first_letter_mask(self):
        result = self.engine._first_letter_mask("Alice")
        self.assertEqual(result, "A****")

        result = self.engine._first_letter_mask("B")
        self.assertEqual(result, "B")

        # Test None handling
        self.assertIsNone(self.engine._first_letter_mask(None))

    def test_tokenize_uuid(self):
        result1 = self.engine._tokenize_uuid("customer1")
        result2 = self.engine._tokenize_uuid("customer1")

        # Same value should get same UUID
        self.assertEqual(result1, result2)

        # Different values should get different UUIDs
        result3 = self.engine._tokenize_uuid("customer2")
        self.assertNotEqual(result1, result3)

        # Test None handling
        self.assertIsNone(self.engine._tokenize_uuid(None))

    def test_tokenize_sequential(self):
        engine = MaskingEngine()  # Fresh engine for clean counter
        result1 = engine._tokenize_sequential("customer1")
        self.assertEqual(result1, 1)

        result2 = engine._tokenize_sequential("customer2")
        self.assertEqual(result2, 2)

        # Same value should get same sequential ID
        result3 = engine._tokenize_sequential("customer1")
        self.assertEqual(result3, 1)

        # Test None handling
        self.assertIsNone(engine._tokenize_sequential(None))

    def test_round_number(self):
        result = self.engine._round_number(52300, 5000)
        self.assertEqual(result, 50000)

        result = self.engine._round_number(34, 10)
        self.assertEqual(result, 30)

        result = self.engine._round_number(37.5, 10)
        self.assertEqual(result, 40)

        # A value that is not a number cannot be masked: fail without naming it.
        with self.assertRaises(ValueError) as raised:
            self.engine._round_number("not_a_number", 10)
        self.assertIn("round", str(raised.exception))
        self.assertNotIn("not_a_number", str(raised.exception))
        # dlt follows `__context__` into `trace.pickle`.
        self.assertIsNone(raised.exception.__context__)

        # An empty string has nothing to hide and loads as NULL.
        self.assertIsNone(self.engine._round_number("", 10))

        # Test None handling
        self.assertIsNone(self.engine._round_number(None, 10))

    def test_range_mask(self):
        result = self.engine._range_mask(45000, 10000)
        self.assertEqual(result, "40000-50000")

        result = self.engine._range_mask(234, 100)
        self.assertEqual(result, "200-300")

        # A value that is not a number cannot be masked: fail without naming it.
        with self.assertRaises(ValueError) as raised:
            self.engine._range_mask("not_a_number", 100)
        self.assertIn("range", str(raised.exception))
        self.assertNotIn("not_a_number", str(raised.exception))
        self.assertIsNone(raised.exception.__context__)

        # An empty string has nothing to hide and loads as NULL.
        self.assertIsNone(self.engine._range_mask("", 100))

        # Test None handling
        self.assertIsNone(self.engine._range_mask(None, 100))

    def test_add_noise(self):
        # Reset seed for consistent test
        random.seed(42)
        result = self.engine._add_noise(100, 0.1)
        # Result should be within 10% of original
        self.assertTrue(90 <= result <= 110)

        # Test integer preservation
        result = self.engine._add_noise(100, 0.1)
        self.assertIsInstance(result, int)

        # Test float preservation
        result = self.engine._add_noise(100.5, 0.1)
        self.assertIsInstance(result, float)

        # A value that is not a number cannot be masked: fail without naming it.
        with self.assertRaises(ValueError) as raised:
            self.engine._add_noise("not_a_number", 0.1)
        self.assertIn("noise", str(raised.exception))
        self.assertNotIn("not_a_number", str(raised.exception))
        self.assertIsNone(raised.exception.__context__)

        # An empty string has nothing to hide and loads as NULL.
        self.assertIsNone(self.engine._add_noise("", 0.1))

        # Test None handling
        self.assertIsNone(self.engine._add_noise(None, 0.1))

    def test_year_only(self):
        test_date = date(2024, 3, 15)
        result = self.engine._year_only(test_date)
        self.assertEqual(result, 2024)

        test_datetime = datetime(2024, 3, 15, 10, 30)
        result = self.engine._year_only(test_datetime)
        self.assertEqual(result, 2024)

        # Test string date
        result = self.engine._year_only("2024-03-15")
        self.assertEqual(result, 2024)

        # An eight-digit date, as a CSV reader may hand it over.
        self.assertEqual(self.engine._year_only(19900515), 1990)
        self.assertEqual(self.engine._year_only("19900515"), 1990)

        # A value that is not a date cannot be masked: fail without naming it.
        with self.assertRaises(ValueError) as raised:
            self.engine._year_only("not_a_date")
        self.assertIn("year_only", str(raised.exception))
        self.assertNotIn("not_a_date", str(raised.exception))
        self.assertIsNone(raised.exception.__context__)

        # An empty string has nothing to hide and loads as NULL.
        self.assertIsNone(self.engine._year_only(""))

        # Test None handling
        self.assertIsNone(self.engine._year_only(None))

    def test_month_year(self):
        test_date = date(2024, 3, 15)
        result = self.engine._month_year(test_date)
        self.assertEqual(result, "2024-03")

        test_datetime = datetime(2024, 3, 15, 10, 30)
        result = self.engine._month_year(test_datetime)
        self.assertEqual(result, "2024-03")

        # Test string date
        result = self.engine._month_year("2024-03-15")
        self.assertEqual(result, "2024-03")

        # An eight-digit date, as a CSV reader may hand it over.
        self.assertEqual(self.engine._month_year(19900515), "1990-05")
        self.assertEqual(self.engine._month_year("19900515"), "1990-05")

        # A value that is not a date cannot be masked: fail without naming it.
        with self.assertRaises(ValueError) as raised:
            self.engine._month_year("not_a_date")
        self.assertIn("month_year", str(raised.exception))
        self.assertNotIn("not_a_date", str(raised.exception))
        self.assertIsNone(raised.exception.__context__)

        # An empty string has nothing to hide and loads as NULL.
        self.assertIsNone(self.engine._month_year(""))

        # Test None handling
        self.assertIsNone(self.engine._month_year(None))

    def test_date_shift(self):
        random.seed(42)
        result = self.engine._date_shift(date(2024, 3, 15), 0)
        self.assertEqual(result, date(2024, 3, 15))

        result = self.engine._date_shift("2024-03-15", 0)
        self.assertEqual(result, "2024-03-15")

        # An eight-digit date, as a CSV reader may hand it over.
        self.assertEqual(self.engine._date_shift(19900515, 0), "1990-05-15")
        self.assertEqual(self.engine._date_shift("19900515", 0), "1990-05-15")
        self.assertEqual(
            self.engine._as_date(19900515, "date_shift"), datetime(1990, 5, 15)
        )

        # A value that is not a date cannot be masked: fail without naming it.
        with self.assertRaises(ValueError) as raised:
            self.engine._date_shift("not_a_date", 30)
        self.assertIn("date_shift", str(raised.exception))
        self.assertNotIn("not_a_date", str(raised.exception))
        self.assertIsNone(raised.exception.__context__)

        # An empty string has nothing to hide and loads as NULL.
        self.assertIsNone(self.engine._date_shift("", 30))

        # Test None handling
        self.assertIsNone(self.engine._date_shift(None, 30))

    def test_random_masks_decimals_dates_and_datetimes(self):
        random.seed(42)

        # A Decimal stays a Decimal of a similar magnitude, not its text.
        value = Decimal("1234.56")
        result = self.engine._random_replace(value)
        self.assertIs(type(result), Decimal)
        self.assertNotEqual(result, value)
        self.assertTrue(0 <= result < value * 3)
        self.assertEqual(result.as_tuple().exponent, value.as_tuple().exponent)
        self.assertLessEqual(
            len(result.as_tuple().digits), len(value.as_tuple().digits)
        )

        # The mask keeps the scale and digit budget at the column limit too.
        limit_value = Decimal("999.99")
        limit_result = self.engine._random_replace(limit_value)
        self.assertEqual(
            limit_result.as_tuple().exponent, limit_value.as_tuple().exponent
        )
        self.assertLessEqual(limit_result, limit_value)

        # A date at the top of the supported range shifts backwards instead of
        # overflowing.
        self.assertLess(self.engine._random_replace(date.max), date.max)

        day = date(2024, 3, 15)
        result = self.engine._random_replace(day)
        self.assertIs(type(result), date)
        self.assertNotEqual(result, day)

        moment = datetime(2024, 3, 15, 10, 30, 45)
        result = self.engine._random_replace(moment)
        self.assertIs(type(result), datetime)
        self.assertNotEqual(result, moment)

        # An all-zero shift would leave the value in clear, so it never draws one.
        random.seed(0)
        for _ in range(100):
            self.assertNotEqual(self.engine._random_replace(day), day)
            self.assertNotEqual(self.engine._random_replace(moment), moment)

    def test_get_masking_function(self):
        # Test hash algorithms
        func = self.engine.get_masking_function("hash")
        self.assertIsNotNone(func)

        func = self.engine.get_masking_function("sha256")
        self.assertIsNotNone(func)

        func = self.engine.get_masking_function("md5")
        self.assertIsNotNone(func)

        # Test with parameters
        func = self.engine.get_masking_function("partial", "3")
        result = func("testing")
        self.assertEqual(result, "tes*ing")

        func = self.engine.get_masking_function("round", "100")
        result = func(456)
        self.assertEqual(result, 500)

        # Test fixed value
        func = self.engine.get_masking_function("fixed", "MASKED")
        result = func("anything")
        self.assertEqual(result, "MASKED")

        # Test unknown algorithm
        with self.assertRaises(ValueError):
            self.engine.get_masking_function("unknown_algo")


class TestCreateMaskingMapper(unittest.TestCase):
    def test_create_masking_mapper_basic(self):
        mask_configs = ["email:hash", "phone:partial:3", "ssn:redact"]

        mapper = create_masking_mapper(mask_configs)

        row = {
            "email": "test@example.com",
            "phone": "555-123-4567",
            "ssn": "123-45-6789",
            "name": "John Doe",
        }

        result = mapper(row)

        # Email should be hashed
        self.assertEqual(
            result["email"],
            "973dfe463ec85785f5f95af5ba3906eedb2d931c24e69824a89ea65dba4e813b",
        )

        # Phone should be partially masked
        self.assertTrue("*" in result["phone"])

        # SSN should be redacted
        self.assertEqual(result["ssn"], "REDACTED")

        # Name should be unchanged
        self.assertEqual(result["name"], "John Doe")

    def test_create_masking_mapper_empty_config(self):
        mapper = create_masking_mapper([])

        row = {"email": "test@example.com"}
        result = mapper(row)

        # Should return unchanged
        self.assertEqual(result, row)

    def test_create_masking_mapper_non_dict_row(self):
        mask_configs = ["email:hash"]
        mapper = create_masking_mapper(mask_configs)

        # Non-dict should be returned unchanged
        result = mapper("not a dict")
        self.assertEqual(result, "not a dict")

        result = mapper(None)
        self.assertIsNone(result)

        result = mapper(123)
        self.assertEqual(result, 123)

    def test_create_masking_mapper_missing_column(self):
        mask_configs = ["email:hash", "phone:redact"]
        mapper = create_masking_mapper(mask_configs)

        row = {"name": "John Doe"}  # No email or phone
        result = mapper(row)

        # Should not add new columns, just return unchanged
        self.assertEqual(result, {"name": "John Doe"})

    def test_create_masking_mapper_with_numeric_masks(self):
        mask_configs = ["age:round:10", "salary:range:10000", "score:noise:0.1"]

        # Set seed for reproducible noise test
        random.seed(42)

        mapper = create_masking_mapper(mask_configs)

        row = {"age": 34, "salary": 45000, "score": 100}

        result = mapper(row)

        self.assertEqual(result["age"], 30)
        self.assertEqual(result["salary"], "40000-50000")
        # Score should be within noise range
        self.assertTrue(90 <= result["score"] <= 110)

    def test_create_masking_mapper_error_handling(self):
        mask_configs = ["value:round:10"]  # round expects numeric
        mapper = create_masking_mapper(mask_configs)

        # A number too large for a float makes the mask raise. The row must not
        # load with the value in clear.
        row = {"value": 10**400}
        with self.assertRaisesRegex(
            ValueError, "Failed to mask column 'value'"
        ) as raised:
            mapper(row)

        self.assertIsInstance(raised.exception.__cause__, OverflowError)

        # But for valid numeric it should work
        row2 = {"value": 123}
        result2 = mapper(row2)
        self.assertEqual(result2["value"], 120)

    def test_a_text_value_a_numeric_mask_cannot_read_fails_the_dict_row(self):
        # A text column configured as `note:round:10` must not load its values in
        # clear: the message names the column and the mask, never the value.
        mapper = create_masking_mapper(["note:round:10"])

        text = "Alice's private note"
        with self.assertRaises(ValueError) as raised:
            mapper({"note": text, "id": 1})
        message = str(raised.exception)
        self.assertIn("note", message)
        self.assertIn("round", message)
        self.assertNotIn(text, message)
        # dlt follows `__context__` even when the cause is suppressed, so the
        # parsing error must not carry the value as its context.
        cause = raised.exception.__cause__
        assert isinstance(cause, ValueError)
        self.assertIsNone(cause.__context__)

        # An empty string hides nothing: it loads as NULL.
        result = mapper({"note": "", "id": 1})
        self.assertIsNone(result["note"])

    def test_a_text_value_a_numeric_mask_cannot_read_fails_an_arrow_item(self):
        import pyarrow as pa

        mapper = create_masking_mapper(["note:round:10"])
        for kind in (pa.table, pa.record_batch):
            text = "Alice's private note"
            item = kind({"note": [text], "id": [1]})
            with self.assertRaises(ValueError) as raised:
                mapper(item)
            message = str(raised.exception)
            self.assertIn("round", message)
            self.assertNotIn(text, message)

            # An empty string hides nothing: it loads as NULL.
            empty = mapper(kind({"note": [""], "id": [1]}))
            self.assertEqual(empty.column("note").to_pylist(), [None])
            # Alone in its batch it takes the integer type `round` gives a value.
            alone = mapper(kind({"note": [""]}))
            self.assertEqual(alone.schema.field("note").type, pa.int64())
            self.assertEqual(alone.column("note").to_pylist(), [None])

    def test_create_masking_mapper_arrow_items(self):
        import pyarrow as pa

        mapper = create_masking_mapper(["email:hash"])
        data = {"email": ["test@example.com"], "name": ["John Doe"]}

        for item in (pa.table(data), pa.record_batch(data)):
            result = mapper(item)

            self.assertIs(type(result), type(item))
            self.assertEqual(
                result.column("email").to_pylist(),
                ["973dfe463ec85785f5f95af5ba3906eedb2d931c24e69824a89ea65dba4e813b"],
            )
            self.assertEqual(result.column("name").to_pylist(), ["John Doe"])

    def test_create_masking_mapper_arrow_items_keep_unmasked_columns(self):
        import pyarrow as pa

        mapper = create_masking_mapper(["email:hash"])
        schema = pa.schema(
            [
                pa.field("email", pa.string()),
                pa.field("id", pa.int64(), nullable=False, metadata={"k": "v"}),
                pa.field("big", pa.int64()),
            ],
            metadata={"source": "test"},
        )
        data = {
            "email": ["a@example.com", None],
            "id": [1, 2],
            "big": [2**53 + 1, None],
        }

        for item in (
            pa.table(data, schema=schema),
            pa.record_batch(data, schema=schema),
        ):
            result = mapper(item)

            self.assertEqual(result.schema.metadata, schema.metadata)
            self.assertEqual(result.schema.field("id"), schema.field("id"))
            self.assertEqual(result.schema.field("big"), schema.field("big"))
            self.assertEqual(result.column("big").to_pylist(), [2**53 + 1, None])

    def test_create_masking_mapper_arrow_item_without_masked_column(self):
        import pyarrow as pa

        mapper = create_masking_mapper(["email:hash"])
        for item in (pa.table({"id": [1]}), pa.record_batch({"id": [1]})):
            self.assertIs(mapper(item), item)


class TestMaskingArrowParity(unittest.TestCase):
    """Arrow items mask the same values, in the same order, as before."""

    def test_a_null_stays_null(self):
        import pandas as pd
        import pyarrow as pa

        frame = pd.DataFrame(
            {
                "e": pd.array(["a@example.com", None], dtype="object"),
                "v": pd.array([1, None], dtype="Int64"),
            }
        )
        items = [
            pa.table({"e": ["a@example.com", None], "v": [1, None]}),
            pa.record_batch({"e": ["a@example.com", None], "v": [1, None]}),
            pa.Table.from_pandas(frame),
            pa.RecordBatch.from_pandas(frame),
        ]
        for item in items:
            result = create_masking_mapper(["e:sha256", "v:sha256"])(item)

            self.assertEqual(
                result.column("e").to_pylist(),
                [hashlib.sha256(b"a@example.com").hexdigest(), None],
            )
            self.assertEqual(
                result.column("v").to_pylist(),
                [hashlib.sha256(b"1").hexdigest(), None],
            )
            self.assertNotIn(b"pandas", result.schema.metadata or {})
            result.to_pandas()

    def test_an_integer_hashes_the_same_with_and_without_a_null_beside_it(self):
        import pyarrow as pa

        mapper = create_masking_mapper(["v:sha256"])
        expected = [
            hashlib.sha256(str(2**53 + 1).encode()).hexdigest(),
            hashlib.sha256(b"7").hexdigest(),
        ]
        for kind in (pa.table, pa.record_batch):
            without_null = mapper(kind({"v": pa.array([2**53 + 1, 7], pa.int64())}))
            with_null = mapper(kind({"v": pa.array([2**53 + 1, 7, None], pa.int64())}))

            self.assertEqual(without_null.column("v").to_pylist(), expected)
            self.assertEqual(with_null.column("v").to_pylist(), [*expected, None])
            self.assertEqual(mapper({"v": 2**53 + 1})["v"], expected[0])

    def test_sequential_tokens_follow_the_mask_order(self):
        import pyarrow as pa

        configs = ["b:sequential", "a:sequential"]
        row = create_masking_mapper(configs)({"a": "alice", "b": "bob"})
        for item in (
            pa.table({"a": ["alice"], "b": ["bob"]}),
            pa.record_batch({"a": ["alice"], "b": ["bob"]}),
        ):
            result = create_masking_mapper(configs)(item)

            self.assertEqual(
                (result.column("a")[0].as_py(), result.column("b")[0].as_py()),
                (row["a"], row["b"]),
            )

    def test_a_column_pandas_metadata_makes_the_index_is_masked(self):
        # pandas would read such a column back as the index, but it is an ordinary
        # column of the Arrow item and loads like one, so it is masked like one.
        import pandas as pd
        import pyarrow as pa

        frame = pd.DataFrame({"v": ["x"]}, index=pd.Index(["secret"], name="email"))
        for item in (
            pa.Table.from_pandas(frame),
            pa.RecordBatch.from_pandas(frame),
        ):
            result = create_masking_mapper(["email:redact", "v:redact"])(item)

            self.assertEqual(result.column("email").to_pylist(), ["REDACTED"])
            self.assertEqual(result.column("v").to_pylist(), ["REDACTED"])
            self.assertNotIn(b"pandas", result.schema.metadata or {})

    def test_a_value_the_mask_cannot_read_is_refused(self):
        import pyarrow as pa

        stamp = pa.scalar(1_700_000_000_123_456_789, pa.timestamp("ns", tz="UTC"))
        # Each mask here cannot read these values, so they fail the run rather
        # than loading in clear as they are.
        cases = [
            ("year_only", pa.array([2**63 + 1, None], pa.uint64())),
            ("round", pa.array([stamp, None], stamp.type)),
            ("round", pa.array([stamp, stamp, None], stamp.type).dictionary_encode()),
            ("round", pa.array([[stamp.as_py()], None], pa.list_(stamp.type))),
            ("round", pa.array([12_345, None], pa.time64("ns"))),
            (
                "round",
                pa.array([[], [("x", 1)], None], pa.map_(pa.string(), pa.int64())),
            ),
        ]
        for algorithm, array in cases:
            field = pa.field("v", array.type, metadata={"k": "v"})
            for kind in (pa.Table, pa.RecordBatch):
                item = kind.from_arrays([array], schema=pa.schema([field]))
                with self.assertRaises(ValueError) as raised:
                    create_masking_mapper([f"v:{algorithm}"])(item)

                self.assertIn(algorithm, str(raised.exception))

    def test_an_all_null_masked_column_takes_the_null_type(self):
        # Kept, it would carry its source type into a load whose other batches
        # carry the mask's, which dlt refuses to put together. The unmasked
        # column keeps the batch's rows when dlt drops the `null` one.
        import pyarrow as pa

        for array in (
            pa.array([None, None], pa.int64()),
            pa.array([None, None], pa.string()),
            pa.array([None], pa.int64()).dictionary_encode(),
        ):
            for kind in (pa.Table, pa.RecordBatch):
                ids = pa.array(range(len(array)))
                item = kind.from_arrays([array, ids], ["v", "id"])
                result = create_masking_mapper(["v:sha256"])(item)

                self.assertEqual(result.schema.field("v").type, pa.null())
                self.assertEqual(result.column("v").null_count, len(array))

    def test_an_all_null_masked_column_takes_the_type_the_mask_gave_it_before(self):
        # Whether the mask changes the type (sha256, range) or keeps it (round,
        # date_shift), a later all-NULL column matches what earlier items carried.
        import pyarrow as pa

        day = date(2024, 1, 2)
        cases = [
            ("sha256", pa.array([1, 2], pa.int64())),
            ("round", pa.array([0, 10], pa.int64())),
            ("range", pa.array([1, 2], pa.int64())),
            ("date_shift:0", pa.array([day, day], pa.date64())),
        ]
        for algorithm, values in cases:
            for kind in (pa.Table, pa.RecordBatch):
                mapper = create_masking_mapper([f"v:{algorithm}"])
                first = mapper(kind.from_arrays([values], ["v"]))
                nulls = pa.nulls(3, values.type)
                second = mapper(kind.from_arrays([nulls], ["v"]))

                self.assertEqual(
                    second.schema.field("v").type, first.schema.field("v").type
                )
                self.assertEqual(second.column("v").null_count, 3)

    def test_mappers_sharing_an_engine_share_tokens_but_not_remembered_types(self):
        # One mapper per resource: what a mask gave one table's column does not
        # type another table's, while a value keeps one token across tables.
        import pyarrow as pa

        from omniload.codec.masking import MaskingEngine

        engine = MaskingEngine()
        first = create_masking_mapper(["v:round", "t:sequential"], engine)
        second = create_masking_mapper(["v:round", "t:sequential"], engine)

        numbers = first(pa.table({"v": ["10", "20"], "t": ["x", "y"]}))
        nulls = second(pa.table({"v": pa.nulls(2, pa.string()), "t": ["y", "z"]}))

        self.assertEqual(numbers.schema.field("v").type, pa.int64())
        self.assertEqual(nulls.schema.field("v").type, pa.null())
        self.assertEqual(numbers.column("t").to_pylist(), [1, 2])
        self.assertEqual(nulls.column("t").to_pylist(), [2, 3])

    def test_a_remembered_type_is_matched_by_equality_not_by_its_text(self):
        # These two struct types print alike but are not equal: the second has one
        # field whose name is the first one's whole field list.
        import pyarrow as pa

        two_fields = pa.struct([("a", pa.int64()), ("b", pa.int64())])
        one_field = pa.struct([("a: int64, b", pa.int64())])
        self.assertEqual(str(two_fields), str(one_field))
        self.assertFalse(two_fields.equals(one_field))

        # The hash masks either struct, so only a type matched by equality can
        # give the second one the masked type the first remembered.
        mapper = create_masking_mapper(["v:sha256"])
        mapper(pa.table({"v": pa.array([{"a": 1, "b": 2}], two_fields)}))
        nulls = mapper(pa.table({"v": pa.nulls(2, one_field), "id": [1, 2]}))

        self.assertEqual(nulls.schema.field("v").type, pa.null())

    def test_a_masked_number_column_takes_one_type_whatever_its_values(self):
        # dlt refuses batches of one resource whose types differ, so the type a
        # mask gives a column cannot depend on which values a batch holds:
        # `round:10` hands zeros back as the same objects and other values as new
        # ones, and a NaN-only batch rounds to NaN.
        import pyarrow as pa

        widths = {
            pa.int8(): 100,
            pa.int16(): 30_000,
            pa.int32(): 2_000_000,
            pa.int64(): 2**40,
            pa.uint8(): 200,
            pa.uint16(): 60_000,
            pa.uint32(): 4_000_000_000,
            pa.uint64(): 2**63 + 5,
        }
        cases = []
        for column_type, large in widths.items():
            batches = [[0, 0, 0], [10, 20, None], [large, 5]]
            for algorithm in ("round:10", "noise:0", "noise"):
                cases.append((column_type, algorithm, batches))
        for column_type in (pa.float16(), pa.float32(), pa.float64()):
            batches = [[0.0, 0.0], [math.nan, math.nan], [1.5, None], [12_345.5, 9.0]]
            for algorithm in ("round:10", "noise:0", "noise", "range"):
                cases.append((column_type, algorithm, batches))
        for column_type, algorithm, batches in cases:
            # pyarrow builds a half-float array from Python floats only by a cast.
            build = pa.float64() if column_type == pa.float16() else column_type
            arrays = [pa.array(values, build).cast(column_type) for values in batches]
            for order in (arrays, arrays[::-1]):
                for kind in (pa.Table, pa.RecordBatch):
                    mapper = create_masking_mapper([f"v:{algorithm}"])
                    types = {
                        mapper(kind.from_arrays([array], ["v"])).schema.field("v").type
                        for array in order
                    }
                    types.discard(pa.null())
                    with self.subTest(column_type=column_type, algorithm=algorithm):
                        self.assertEqual(len(types), 1, types)

    def test_a_nan_only_batch_takes_the_type_the_mask_gave_it_before(self):
        # `round` and `range` hand a NaN back as it is. Typed `null`, a batch of
        # nothing else would lose its rows when it is all a batch holds.
        import pyarrow as pa

        for algorithm, masked_type in (
            ("round:10", pa.int64()),
            ("range", pa.string()),
        ):
            for kind in (pa.Table, pa.RecordBatch):
                mapper = create_masking_mapper([f"v:{algorithm}"])
                first = mapper(kind.from_arrays([pa.array([1.5, 22.5])], ["v"]))
                nans = mapper(kind.from_arrays([pa.array([math.nan] * 2)], ["v"]))

                self.assertEqual(first.schema.field("v").type, masked_type)
                self.assertEqual(nans.schema.field("v").type, masked_type)
                self.assertEqual(nans.column("v").null_count, 2)

    def test_a_batch_of_untyped_masked_columns_alone_keeps_its_source_kind(self):
        # dlt drops a `null` column, and a batch with no other column loses its
        # rows. Typed as its source kind loads, the batch keeps them; a later
        # batch the mask types otherwise fails the run instead.
        import pyarrow as pa

        cases = [
            (pa.array([None, None], pa.int32()), pa.int64()),
            (pa.array([None, None], pa.uint64()), pa.uint64()),
            (pa.array([math.nan, None], pa.float32()), pa.float64()),
            (pa.array([None, None], pa.large_string()), pa.string()),
            (pa.array([None, None], pa.string()).dictionary_encode(), pa.string()),
            (pa.array([None, None], pa.int64()).dictionary_encode(), pa.int64()),
            (pa.array([None, None], pa.date32()), pa.date32()),
            (
                pa.array([None, None], pa.date32()).dictionary_encode(),
                pa.dictionary(pa.int32(), pa.date32()),
            ),
        ]
        for array, source_kind in cases:
            for kind in (pa.Table, pa.RecordBatch):
                mapper = create_masking_mapper(["v:noise", "w:round"])
                nulls = pa.nulls(2, pa.int64())
                item = kind.from_arrays([array, nulls], ["v", "w"])
                result = mapper(item)

                self.assertEqual(result.schema.field("v").type, source_kind)
                self.assertEqual(result.schema.field("w").type, pa.int64())
                self.assertEqual(result.num_rows, 2)
                self.assertEqual(result.column("v").null_count, 2)
                # Later all-NULL batches take the same type, beside another
                # column too, where the type is the one remembered.
                again = mapper(
                    kind.from_arrays(
                        [pa.nulls(1, array.type), pa.array([1])], ["v", "id"]
                    )
                )
                self.assertEqual(again.schema.field("v").type, source_kind)

    def test_a_typed_leading_batch_takes_the_type_a_fixed_output_mask_gives(self):
        # These masks give text, or an integer, for any value, so the leading batch
        # matches the batches after it.
        import pyarrow as pa

        cases = [
            ("sha256", pa.int32(), [1, 2], pa.string()),
            ("hmac:k", pa.float64(), [1.5], pa.string()),
            ("md5", pa.date32(), [date(2024, 1, 2)], pa.string()),
            ("uuid", pa.int64(), [1], pa.string()),
            ("sequential", pa.string(), ["a", "b"], pa.int64()),
            ("sequential", pa.uint64(), [2**63 + 1], pa.uint64()),
            ("hash", pa.int64(), [1], pa.string()),
            ("year_only", pa.date32(), [date(2024, 1, 2)], pa.int64()),
            ("month_year", pa.date32(), [date(2024, 1, 2)], pa.string()),
            ("range:10", pa.int64(), [34], pa.string()),
            ("round:10", pa.float64(), [12.5], pa.int64()),
            ("round:10", pa.decimal128(10, 2), [Decimal("12.5")], pa.int64()),
            ("round:10", pa.string(), ["12.5"], pa.int64()),
            ("round:10", pa.bool_(), [True], pa.int64()),
            ("round:10", pa.uint64(), [2**63 + 10], pa.uint64()),
            ("date_shift:0", pa.int64(), [19900515], pa.string()),
            ("date_shift:0", pa.string(), ["1990-05-15"], pa.string()),
            ("date_shift:0", pa.date32(), [date(1990, 5, 15)], pa.date32()),
            ("date_shift:0", pa.date64(), [date(1990, 5, 15)], pa.date32()),
            (
                "date_shift:0",
                pa.timestamp("us", "UTC"),
                [datetime(1990, 5, 15, tzinfo=timezone.utc)],
                pa.timestamp("us", "UTC"),
            ),
            (
                "sequential",
                pa.dictionary(pa.int32(), pa.uint64()),
                [2**63 + 1],
                pa.uint64(),
            ),
        ]
        for algorithm, source_type, values, masked_type in cases:
            for kind in (pa.Table, pa.RecordBatch):
                mapper = create_masking_mapper([f"v:{algorithm}"])
                nulls = pa.nulls(2, source_type)
                first = mapper(kind.from_arrays([nulls], ["v"]))
                later = mapper(kind.from_arrays([pa.array(values, source_type)], ["v"]))

                self.assertEqual(first.schema.field("v").type, masked_type)
                self.assertEqual(later.schema.field("v").type, masked_type)

    def test_a_typed_leading_batch_matches_a_column_the_mask_keeps(self):
        # `email` hands an empty value back as it is, so the binary column keeps
        # its own type, dictionary included; the leading all-NULL batch takes it.
        import pyarrow as pa

        empty = b""
        for values in (pa.array([empty]), pa.array([empty]).dictionary_encode()):
            for kind in (pa.Table, pa.RecordBatch):
                mapper = create_masking_mapper(["v:email"])
                nulls = pa.nulls(2, values.type)
                first = mapper(kind.from_arrays([nulls], ["v"]))
                later = mapper(kind.from_arrays([values], ["v"]))

                self.assertEqual(later.schema.field("v").type, values.type)
                self.assertEqual(first.schema.field("v").type, values.type)

    def test_a_typed_leading_batch_matches_the_dates_the_mask_rebuilds(self):
        # `date_shift` rebuilds a dictionary of dates as plain dates, and the
        # leading all-NULL batch takes the same type.
        import pyarrow as pa

        dates = pa.array([date(2024, 1, 2)]).dictionary_encode()
        for kind in (pa.Table, pa.RecordBatch):
            mapper = create_masking_mapper(["v:date_shift:0"])
            first = mapper(kind.from_arrays([pa.nulls(2, dates.type)], ["v"]))
            later = mapper(kind.from_arrays([dates], ["v"]))

            self.assertEqual(first.schema.field("v").type, pa.date32())
            self.assertEqual(later.schema.field("v").type, pa.date32())

    def test_an_empty_batch_of_untyped_masked_columns_stays_null(self):
        # No rows to keep: the batch loads beside any type the column takes later.
        import pyarrow as pa

        for kind in (pa.Table, pa.RecordBatch):
            item = kind.from_arrays([pa.array([], pa.int64())], ["v"])
            result = create_masking_mapper(["v:sha256"])(item)

            self.assertEqual(result.schema.field("v").type, pa.null())

    def test_a_timestamp_the_mask_hands_back_as_nat_is_kept_as_it_is(self):
        # The lowest nanosecond timestamp reads back as pandas' `NaT`, which
        # loads as NULL when a column is rebuilt; this one is not rebuilt.
        import pyarrow as pa

        array = pa.array([-(2**63), -(2**63)], pa.timestamp("ns"))
        for kind in (pa.Table, pa.RecordBatch):
            item = kind.from_arrays([array], ["v"])
            result = create_masking_mapper(["v:round"])(item)

            self.assertEqual(result.schema.field("v").type, array.type)
            self.assertTrue(result.column("v").equals(item.column("v")))

    def test_a_text_column_the_mask_returns_unchanged_takes_the_masked_type(self):
        # `first_letter` returns a one-letter value as it is and masks the rest;
        # the batch it leaves alone loads as `string` like the others.
        import pyarrow as pa

        for column_type in (pa.large_string(), pa.string_view()):
            mapper = create_masking_mapper(["v:first_letter"])
            short = mapper(pa.table({"v": pa.array(["a", "b"], column_type)}))
            long = mapper(pa.table({"v": pa.array(["abc", "b"], column_type)}))

            self.assertEqual(short.schema.field("v").type, pa.string())
            self.assertEqual(long.schema.field("v").type, pa.string())
            self.assertEqual(short.column("v").to_pylist(), ["a", "b"])

    def test_a_python_defined_extension_type_can_be_masked(self):
        import pyarrow as pa

        class IntExtension(pa.ExtensionType):
            def __init__(self):
                super().__init__(pa.int64(), "test.int_extension")

            def __arrow_ext_serialize__(self):
                return b""

            @classmethod
            def __arrow_ext_deserialize__(cls, storage_type, serialized):
                return cls()

        storage = pa.array([1, None], pa.int64())
        array = pa.ExtensionArray.from_storage(IntExtension(), storage)
        for algorithm in ("sha256", "round"):
            mapper = create_masking_mapper([f"v:{algorithm}"])
            result = mapper(pa.table({"v": array}))
            self.assertEqual(result.num_rows, 2)

    def test_random_masks_arrow_decimal_date_and_timestamp_columns(self):
        import pyarrow as pa

        day = date(2024, 3, 15)
        moment = datetime(2024, 3, 15, 10, 30, 45)
        amount = Decimal("1234.56")
        for kind in (pa.Table, pa.RecordBatch):
            result = create_masking_mapper(["d:random"])(
                kind.from_arrays([pa.array([day])], ["d"])
            )
            self.assertTrue(pa.types.is_date(result.schema.field("d").type))
            masked = result.column("d")[0].as_py()
            self.assertIs(type(masked), date)
            self.assertNotEqual(masked, day)

            result = create_masking_mapper(["d:random"])(
                kind.from_arrays([pa.array([moment], pa.timestamp("us"))], ["d"])
            )
            self.assertEqual(result.schema.field("d").type, pa.timestamp("us"))
            masked = result.column("d")[0].as_py()
            self.assertIs(type(masked), datetime)
            self.assertNotEqual(masked, moment)

            result = create_masking_mapper(["d:random"])(
                kind.from_arrays([pa.array([amount], pa.decimal128(10, 2))], ["d"])
            )
            self.assertEqual(result.schema.field("d").type, pa.decimal128(10, 2))
            masked = result.column("d")[0].as_py()
            self.assertIs(type(masked), Decimal)
            self.assertNotEqual(masked, amount)

    def test_random_keeps_the_decimal_type_of_every_batch(self):
        # The batches need different digit counts, and one holds only NULL.
        import pyarrow as pa

        batches = [["1.10", "2.20"], [None, None], ["12345.67", "0.05"], ["-7.00"]]
        plain = pa.decimal128(10, 2)
        cases = [
            (plain, plain),
            (pa.decimal256(60, 2), pa.decimal256(60, 2)),
            (pa.dictionary(pa.int32(), plain), plain),
        ]
        for source_type, masked_type in cases:
            for kind in (pa.Table, pa.RecordBatch):
                mapper = create_masking_mapper(["d:random"])
                for batch in batches:
                    with self.subTest(type=str(source_type), kind=kind, batch=batch):
                        values = [value and Decimal(value) for value in batch]
                        array = pa.array(values, masked_type)
                        if pa.types.is_dictionary(source_type):
                            array = array.dictionary_encode()
                        self.assertEqual(array.type, source_type)
                        result = mapper(kind.from_arrays([array], ["d"]))

                        self.assertEqual(result.schema.field("d").type, masked_type)
                        self.assertEqual(
                            result.column("d").null_count, values.count(None)
                        )

    def test_random_refuses_a_value_it_has_no_replacement_for(self):
        # A time, binary data or a JSON object would load as its own text, so
        # unmasked. The message names the column and the kind, never the value.
        import pyarrow as pa

        private = "private-73"
        cases = [
            (time(10, 30), "a time", pa.time64("us")),
            (private.encode(), "binary data", pa.binary()),
            ({"a": private}, "a value of type dict", None),
        ]
        for value, kind, arrow_type in cases:
            with self.subTest(kind=kind):
                with self.assertRaises(ValueError):
                    MaskingEngine()._random_replace(value)

                mapper = create_masking_mapper(["d:random"])
                with self.assertRaises(ValueError) as raised:
                    mapper({"d": value, "id": 1})
                message = str(raised.exception)
                self.assertEqual(
                    message,
                    f"Cannot mask column 'd': the mask does not apply to {kind} "
                    "and would load it unmasked",
                )
                self.assertNotIn(private, message)
                if arrow_type is None:
                    continue
                for table in (pa.Table, pa.RecordBatch):
                    item = table.from_arrays([pa.array([value], arrow_type)], ["d"])
                    with self.assertRaises(ValueError) as raised:
                        mapper(item)
                    self.assertEqual(str(raised.exception), message)

                    # A column without a value has nothing to load unmasked.
                    nulls = table.from_arrays([pa.nulls(2, arrow_type)], ["d"])
                    self.assertEqual(mapper(nulls).column("d").null_count, 2)

    def test_masked_values_inference_cannot_hold_keep_the_column_type(self):
        import pyarrow as pa

        stamp = pa.scalar(1_700_000_000_123_456_789, pa.timestamp("ns", tz="UTC"))
        big = 2**63 + 2**61
        for kind in (pa.Table, pa.RecordBatch):
            # A shifted timestamp keeps its nanoseconds and time zone, decoded
            # from a dictionary too.
            for array in (
                pa.array([stamp, None], stamp.type),
                pa.array([stamp, stamp, None], stamp.type).dictionary_encode(),
            ):
                item = kind.from_arrays([array], ["v"])
                result = create_masking_mapper(["v:date_shift:0"])(item)

                self.assertEqual(result.schema.field("v").type, stamp.type)
                self.assertEqual(result.column("v")[0].value, stamp.value)
                self.assertEqual(result.column("v").to_pylist(), array.to_pylist())

            # A changed unsigned integer above the int64 range stays unsigned.
            item = kind.from_arrays([pa.array([big, None], pa.uint64())], ["v"])
            result = create_masking_mapper(["v:noise:0.01"])(item)

            self.assertEqual(result.schema.field("v").type, pa.uint64())
            value = result.column("v")[0].as_py()
            self.assertTrue(2**63 < value < 2**64 and value != big)

    def test_values_of_another_kind_beside_dates_are_refused(self):
        import pyarrow as pa

        # `date_shift` reads dates and date strings; a number beside them fails
        # the run rather than loading in clear as microseconds since the epoch.
        for kind in (pa.Table, pa.RecordBatch):
            item = kind.from_arrays([pa.array([2024, 12345678, None])], ["v"])
            with self.assertRaisesRegex(ValueError, "date_shift"):
                create_masking_mapper(["v:date_shift"])(item)

    def test_a_datetime_beside_a_date_is_refused(self):
        import pyarrow as pa

        both = pa.UnionArray.from_dense(
            pa.array([0, 1], pa.int8()),
            pa.array([0, 0], pa.int32()),
            [pa.array([date(2024, 1, 2)]), pa.array([datetime(2024, 1, 2, 3, 4)])],
        )
        for kind in (pa.Table, pa.RecordBatch):
            item = kind.from_arrays([both], ["v"])
            with self.assertRaisesRegex(ValueError, "dates or times"):
                create_masking_mapper(["v:date_shift:0"])(item)

    def test_a_nan_beside_dates_reads_as_null(self):
        import pyarrow as pa

        # `date_shift` returns a NaN as it is, which loads as NULL rather than
        # failing as a value it cannot read as a date.
        both = pa.UnionArray.from_dense(
            pa.array([0, 1, 1], pa.int8()),
            pa.array([0, 0, 1], pa.int32()),
            [
                pa.array([date(2024, 1, 2)]),
                pa.array([float("nan"), None]),
            ],
        )
        for kind in (pa.Table, pa.RecordBatch):
            item = kind.from_arrays([both], ["v"])
            result = create_masking_mapper(["v:date_shift:0"])(item)

            self.assertEqual(result.column("v").null_count, 2)
            self.assertTrue(pa.types.is_date(result.schema.field("v").type))

    def test_a_nat_beside_a_date_reads_as_null(self):
        import pyarrow as pa

        # The smallest nanosecond timestamp reaches the mask as pandas' `NaT`, which
        # loads as NULL rather than counting as a datetime beside the date.
        both = pa.UnionArray.from_dense(
            pa.array([0, 1], pa.int8()),
            pa.array([0, 0], pa.int32()),
            [
                pa.array([date(2024, 1, 2)]),
                pa.array([-(2**63)], pa.timestamp("ns")),
            ],
        )
        for kind in (pa.Table, pa.RecordBatch):
            item = kind.from_arrays([both], ["v"])
            result = create_masking_mapper(["v:date_shift:0"])(item)

            self.assertEqual(result.column("v").to_pylist(), [date(2024, 1, 2), None])

    def test_mixed_mask_results_are_not_forced_into_a_list_column(self):
        import pyarrow as pa

        # `partial` leaves an empty list as it is and turns a list into its text.
        array = pa.array([[], ["alice"], None], pa.list_(pa.string()))
        for kind in (pa.Table, pa.RecordBatch):
            item = kind.from_arrays([array], ["v"])
            with self.assertRaises(pa.ArrowException):
                create_masking_mapper(["v:partial"])(item)

    def test_a_nan_a_mask_returns_reads_as_null(self):
        import pyarrow as pa

        for kind in (pa.Table, pa.RecordBatch):
            item = kind.from_arrays([pa.array([1.0, float("nan")])], ["v"])
            result = create_masking_mapper(["v:range:100"])(item)

            self.assertEqual(result.column("v").to_pylist(), ["0-100", None])

    def test_a_masked_field_keeps_its_metadata(self):
        import pyarrow as pa

        schema = pa.schema([pa.field("e", pa.string(), metadata={"k": "v"})])
        for kind in (pa.Table, pa.RecordBatch):
            item = kind.from_arrays([pa.array(["x"])], schema=schema)
            result = create_masking_mapper(["e:sha256"])(item)

            self.assertEqual(result.schema.field("e").metadata, {b"k": b"v"})

    def test_a_duplicate_column_name_is_refused(self):
        import pyarrow as pa

        arrays = [pa.array(["x"]), pa.array(["y"])]
        for item in (
            pa.Table.from_arrays(arrays, ["e", "e"]),
            pa.RecordBatch.from_arrays(arrays, ["e", "e"]),
        ):
            with self.assertRaisesRegex(ValueError, "more than one column"):
                create_masking_mapper(["e:redact"])(item)

    def test_an_empty_item_keeps_its_kind_and_unmasked_fields(self):
        import pyarrow as pa

        data = {
            "email": pa.array([], type=pa.string()),
            "id": pa.array([], type=pa.int64()),
        }
        for item in (pa.table(data), pa.record_batch(data)):
            result = create_masking_mapper(["email:sha256"])(item)

            self.assertIs(type(result), type(item))
            self.assertEqual(result.num_rows, 0)
            self.assertEqual(result.schema.field("id"), item.schema.field("id"))


@pytest.mark.parametrize(
    "fragment",
    ["#use_pyarrow=true", ""],
    ids=["record-batches", "rows"],
)
def test_a_masked_parquet_column_loads_hashed(tmp_path, fragment):
    # `use_pyarrow` makes the Parquet reader yield Arrow record batches; without it
    # the reader yields dict rows. Both have to load the same rows: the hash, not
    # the address, NULL as NULL, and an integer hashed as the integer it is.
    source = tmp_path / "source.parquet"
    pa.parquet.write_table(
        pa.table(
            {
                "email": ["a@example.com", "b@example.com", None],
                "id": pa.array([1, None, 2**53 + 1], type=pa.int64()),
                "big": pa.array([2**53 + 1, None, 3], type=pa.int64()),
            }
        ),
        source,
    )
    dest = tmp_path / "warehouse.duckdb"

    result = invoke_ingest_command(
        f"file://{source}{fragment}",
        "rows",
        f"duckdb:///{dest}",
        "main.t",
        mask=["email:sha256", "id:sha256"],
        print_output=False,
    )

    assert result.exit_code == 0, result.output
    with duckdb.connect(str(dest), read_only=True) as connection:
        rows = connection.execute(
            "SELECT email, id, big, typeof(big) FROM main.t ORDER BY big NULLS LAST"
        ).fetchall()

    def sha(value):
        return hashlib.sha256(str(value).encode()).hexdigest()

    assert rows == [
        (None, sha(2**53 + 1), 3, "BIGINT"),
        (sha("a@example.com"), sha(1), 2**53 + 1, "BIGINT"),
        (sha("b@example.com"), None, None, "BIGINT"),
    ]


@pytest.mark.parametrize(
    "null_first", [True, False], ids=["null-first", "values-first"]
)
def test_a_masked_column_null_in_a_whole_batch_loads(tmp_path, null_first):
    # Each row group reaches the mask as its own record batch; one holds no value
    # in the masked column, the other holds integers it hashes to text.
    nulls, values = [None] * 10_000, list(range(10_000))
    ids = nulls + values if null_first else values + nulls
    source = tmp_path / "source.parquet"
    pa.parquet.write_table(
        pa.table(
            {
                "id": pa.array(ids, pa.int64()),
                "n": pa.array(range(20_000), pa.int64()),
            }
        ),
        source,
        row_group_size=10_000,
    )
    dest = tmp_path / "warehouse.duckdb"

    result = invoke_ingest_command(
        f"file://{source}#use_pyarrow=true",
        "rows",
        f"duckdb:///{dest}",
        "main.t",
        mask=["id:sha256"],
        print_output=False,
    )

    assert result.exit_code == 0, result.output
    with duckdb.connect(str(dest), read_only=True) as connection:
        counts = connection.execute(
            "SELECT count(*), count(id), any_value(typeof(id)) FROM main.t"
        ).fetchone()
    assert counts == (20_000, 10_000, "VARCHAR")


@pytest.mark.parametrize("algorithm", ["round:10", "noise:0"])
@pytest.mark.parametrize(
    "zeros_first", [True, False], ids=["zeros-first", "values-first"]
)
def test_a_masked_int32_column_loads_whether_a_batch_changes_or_not(
    tmp_path, algorithm, zeros_first
):
    # Each row group reaches the mask as its own record batch. The mask hands the
    # zeros back as the same objects, as CPython caches small integers, and turns
    # the other row group's values into new ones; both have to load as one type.
    zeros, values = [0] * 10_000, list(range(1_000, 11_000))
    numbers = zeros + values if zeros_first else values + zeros
    source = tmp_path / "source.parquet"
    pa.parquet.write_table(
        pa.table({"n": pa.array(numbers, pa.int32())}),
        source,
        row_group_size=10_000,
    )
    dest = tmp_path / "warehouse.duckdb"

    result = invoke_ingest_command(
        f"file://{source}#use_pyarrow=true",
        "rows",
        f"duckdb:///{dest}",
        "main.t",
        mask=[f"n:{algorithm}"],
        print_output=False,
    )

    assert result.exit_code == 0, result.output
    with duckdb.connect(str(dest), read_only=True) as connection:
        counts = connection.execute(
            "SELECT count(*), count(n), sum((n = 0)::INT), any_value(typeof(n)) "
            "FROM main.t"
        ).fetchone()
    assert counts == (20_000, 20_000, 10_000, "BIGINT")


@pytest.mark.parametrize("algorithm", ["round:10", "range", "noise:0"])
@pytest.mark.parametrize("nans", ["first", "last", "only"])
def test_a_masked_float_column_nan_in_a_whole_batch_loads(tmp_path, algorithm, nans):
    # Each row group reaches the mask as its own record batch, one with nothing
    # but NaN in the masked column. Typed `null` before the mask has typed the
    # column, it loads beside the integers `round` gives the others, or the text
    # `range` gives them, and the unmasked column keeps its rows.
    values = [float(i) + 0.5 for i in range(10_000)]
    nan = [math.nan] * 10_000
    numbers = {"first": nan + values, "last": values + nan, "only": nan + nan}[nans]
    source = tmp_path / "source.parquet"
    pa.parquet.write_table(
        pa.table({"id": range(20_000), "n": numbers}),
        source,
        row_group_size=10_000,
    )
    dest = tmp_path / "warehouse.duckdb"

    result = invoke_ingest_command(
        f"file://{source}#use_pyarrow=true",
        "rows",
        f"duckdb:///{dest}",
        "main.t",
        mask=[f"n:{algorithm}"],
        print_output=False,
    )

    assert result.exit_code == 0, result.output
    with duckdb.connect(str(dest), read_only=True) as connection:
        rows = connection.execute("SELECT count(DISTINCT id) FROM main.t").fetchone()
        masked = connection.execute(
            "SELECT count(*) FROM information_schema.columns "
            "WHERE table_name = 't' AND column_name = 'n'"
        ).fetchone()
        if masked == (1,):
            masked = connection.execute("SELECT count(n) FROM main.t").fetchone()
    assert rows == (20_000,)
    assert masked == ((0,) if nans == "only" else (10_000,))


@pytest.mark.parametrize(
    ("algorithm", "source_type", "empty", "loaded"),
    [
        ("round:10", pa.int64(), None, 10_000),
        ("noise:0", pa.float64(), math.nan, 10_000),
        ("sha256", pa.int64(), None, None),
        ("sha256", pa.int64(), None, 10_000),
    ],
    ids=["null-then-ints", "nan-then-floats", "all-null", "null-then-hashes"],
)
def test_a_masked_column_alone_keeps_the_rows_of_a_leading_empty_batch(
    tmp_path, algorithm, source_type, empty, loaded
):
    # Each row group reaches the mask as its own record batch, and the masked
    # column is all the first one holds. Typed `null`, dlt would drop it and the
    # batch's rows with it.
    values = list(range(10_000)) if loaded else [None] * 10_000
    numbers = [empty] * 10_000 + values
    source = tmp_path / "source.parquet"
    pa.parquet.write_table(
        pa.table({"n": pa.array(numbers, source_type, from_pandas=True)}),
        source,
        row_group_size=10_000,
    )
    dest = tmp_path / "warehouse.duckdb"

    result = invoke_ingest_command(
        f"file://{source}#use_pyarrow=true",
        "rows",
        f"duckdb:///{dest}",
        "main.t",
        mask=[f"n:{algorithm}"],
        print_output=False,
    )

    assert result.exit_code == 0, result.output
    with duckdb.connect(str(dest), read_only=True) as connection:
        counts = connection.execute("SELECT count(*), count(n) FROM main.t").fetchone()
    assert counts == (20_000, loaded or 0)


def test_a_masked_column_alone_typed_otherwise_after_an_empty_batch_fails(tmp_path):
    # The leading batch takes the integer type its source loads as, since what
    # `partial` gives depends on the value, and the text after it is another
    # type: dlt refuses the run rather than lose the rows.
    numbers = [None] * 10_000 + list(range(1, 10_001))
    source = tmp_path / "source.parquet"
    pa.parquet.write_table(
        pa.table({"n": pa.array(numbers, pa.int64())}),
        source,
        row_group_size=10_000,
    )
    dest = tmp_path / "warehouse.duckdb"

    result = invoke_ingest_command(
        f"file://{source}#use_pyarrow=true",
        "rows",
        f"duckdb:///{dest}",
        "main.t",
        mask=["n:partial"],
        print_output=False,
    )

    assert result.exit_code != 0
    assert "IncompatibleArrowSchema" in repr(result.exception) + result.output


def test_each_resource_gets_its_own_mapper_and_shares_the_tokens(tmp_path, monkeypatch):
    # A mapper remembers the types it gave its resource's columns, so each
    # resource needs its own; one engine keeps a value's token across them.
    import dlt

    import omniload.codec.filter as codec_filter
    from omniload.api import run_ingest
    from omniload.core.factory import SourceDestinationFactory

    class TwoResources:
        def handles_incrementality(self):
            return True

        def dlt_source(self, uri, table, **kwargs):
            @dlt.resource(name="a")
            def a():
                yield pa.table({"id": ["x", "y"]})

            @dlt.resource(name="b")
            def b():
                yield pa.table({"id": ["y", "z"]})

            @dlt.source
            def both():
                return a(), b()

            return both()

    engines = []
    build = codec_filter.create_masking_filter

    def spy(mask_configs, engine=None):
        engines.append(engine)
        return build(mask_configs, engine)

    monkeypatch.setattr(codec_filter, "create_masking_filter", spy)
    monkeypatch.setattr(
        SourceDestinationFactory, "get_source", lambda self: TwoResources()
    )
    dest = tmp_path / "warehouse.duckdb"

    run_ingest(
        source_uri="influxdb://placeholder",
        dest_uri=f"duckdb:///{dest}",
        source_table="rows",
        dest_table="main.t",
        progress="log",
        mask=["id:sequential"],
    )

    assert len(engines) == 2
    assert engines[0] is engines[1] is not None
    with duckdb.connect(str(dest), read_only=True) as connection:
        ids = connection.execute("SELECT id FROM main.t ORDER BY id").fetchall()
    assert ids == [(1,), (2,), (2,), (3,)]


def _sha256(value):
    return hashlib.sha256(str(value).encode()).hexdigest()


def _create_table(path, columns, rows):
    with duckdb.connect(str(path)) as connection:
        connection.execute("CREATE SCHEMA IF NOT EXISTS shop")
        connection.execute(f"CREATE OR REPLACE TABLE shop.t ({columns})")
        if rows:
            connection.execute(f"INSERT INTO shop.t VALUES {rows}")


def _load_table(source, dest, mask, **options):
    options.setdefault("source_table", "shop.t")
    return run_ingest(
        source_uri=f"duckdb:///{source}",
        dest_uri=f"duckdb:///{dest}",
        dest_table="main.t",
        mask=mask,
        progress="log",
        **options,
    )


def _read_table(dest):
    """The type of each loaded column, dlt's own left out, and the rows in `id` order."""
    with duckdb.connect(str(dest), read_only=True) as connection:
        types = dict(
            connection.execute(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_name = 't' AND NOT starts_with(column_name, '_dlt')"
            ).fetchall()
        )
        names = ", ".join(types)
        relation = connection.execute(f"SELECT {names} FROM main.t ORDER BY id")
        return types, [dict(zip(types, row)) for row in relation.fetchall()]


SQL_BACKENDS = pytest.mark.parametrize("sql_backend", ["sqlalchemy", "pyarrow"])


@SQL_BACKENDS
@pytest.mark.parametrize("column_type", ["DATE", "TIMESTAMP", "TIMESTAMPTZ"])
def test_a_date_mask_on_a_sql_date_column_loads_its_result(
    tmp_path, sql_backend, column_type
):
    # The column was declared as the reflected type: the year loaded as 1970-01-01
    # through `sqlalchemy`, and failed the load through `pyarrow`.
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    _create_table(
        source,
        f"id INT, year {column_type}, month {column_type}, shifted {column_type}",
        "(1, '1990-05-15', '1990-05-15', '1990-05-15'), (2, NULL, NULL, NULL)",
    )

    _load_table(
        source,
        dest,
        ["year:year_only", "month:month_year", "shifted:date_shift:0"],
        sql_backend=sql_backend,
    )

    types, rows = _read_table(dest)
    shifted_type = "DATE" if column_type == "DATE" else "TIMESTAMP"
    shifted = date(1990, 5, 15) if column_type == "DATE" else datetime(1990, 5, 15)
    assert types == {
        "id": "BIGINT",
        "year": "BIGINT",
        "month": "VARCHAR",
        "shifted": shifted_type,
    }
    assert rows[1] == {"id": 2, "year": None, "month": None, "shifted": None}
    assert rows[0]["year"] == 1990
    assert rows[0]["month"] == "1990-05"
    if column_type != "TIMESTAMPTZ":  # loads in UTC, from the session's time zone
        assert rows[0]["shifted"] == shifted


@SQL_BACKENDS
def test_a_masked_sql_column_takes_the_type_of_the_result(tmp_path, sql_backend):
    # A value of another type than the column's goes to a column of its own, such as
    # `day__v_text`, which would show up here. The hashes pin that the mask still
    # reads the source's own values: 12.50, not 12.5.
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    cases = {
        "day": ("DATE", "DATE '1990-05-15'", "hash", "VARCHAR", _sha256("1990-05-15")),
        "clock": ("TIME", "TIME '10:30:00'", "hash", "VARCHAR", _sha256("10:30:00")),
        "price": ("DECIMAL(10,2)", "12.5", "hash", "VARCHAR", _sha256("12.50")),
        "income": ("INT", "45000", "range:10000", "VARCHAR", "40000-50000"),
        "ratio": ("DOUBLE", "1.5", "redact", "VARCHAR", "REDACTED"),
        "raw": ("BLOB", "'abc'::BLOB", "redact", "VARCHAR", "REDACTED"),
        "active": ("BOOLEAN", "true", "sequential", "BIGINT", 1),
        "born": ("INT", "19900515", "date_shift:0", "VARCHAR", "1990-05-15"),
        # DuckDB reflects JSON as text, which holds a token as it is.
        "doc": ("JSON", "'{\"a\": 1}'", "sequential", "VARCHAR", "2"),
        "blank_day": (
            "DATE",
            "DATE '1990-05-15'",
            "fixed:1900-01-01",
            "DATE",
            date(1900, 1, 1),
        ),
        "blank_n": ("INT", "7", "fixed:0", "BIGINT", 0),
        "blank_flag": ("BOOLEAN", "true", "fixed:0", "BOOLEAN", False),
        "blank_at": (
            "TIMESTAMP",
            "TIMESTAMP '1990-05-15 10:00:00'",
            "fixed:1900-01-01",
            "TIMESTAMP",
            datetime(1900, 1, 1),
        ),
        "blank_raw": ("BLOB", "'abc'::BLOB", "fixed:YWJj", "VARCHAR", "YWJj"),
        "label_day": ("DATE", "DATE '1990-05-15'", "fixed:X", "VARCHAR", "X"),
        "card": (
            "BIGINT",
            "4111111111111111",
            "partial:2",
            "VARCHAR",
            "41************11",
        ),
        # These hold the result as it is, and keep their type.
        "salary": ("DECIMAL(10,2)", "52300", "round:5000", "DECIMAL(10,2)", 50_000),
        "account": ("DECIMAL(10,2)", "7", "sequential", "DECIMAL(10,2)", 3),
        "weight": ("DOUBLE", "52.5", "round:10", "DOUBLE", 50.0),
        "text_day": ("VARCHAR", "'1990-05-15'", "year_only", "VARCHAR", "1990"),
        "plain": ("DATE", "DATE '1990-05-15'", None, "DATE", date(1990, 5, 15)),
    }
    _create_table(
        source,
        ", ".join(["id INT", *(f"{name} {case[0]}" for name, case in cases.items())]),
        f"({', '.join(['1', *(case[1] for case in cases.values())])})",
    )

    _load_table(
        source,
        dest,
        [f"{name}:{case[2]}" for name, case in cases.items() if case[2]],
        sql_backend=sql_backend,
    )

    types, rows = _read_table(dest)
    assert types == {"id": "BIGINT", **{name: case[3] for name, case in cases.items()}}
    assert rows == [{"id": 1, **{name: case[4] for name, case in cases.items()}}]


@SQL_BACKENDS
@pytest.mark.parametrize(
    ("column_type", "value", "algorithm", "expected"),
    [
        ("DATE", "'1990-05-15'", "year_only", 1990),
        ("DATE", "'1990-05-15'", "month_year", "1990-05"),
        ("INT", "19900515", "range:1000000", "19000000-20000000"),
        # `round` gives an integer whatever the column holds.
        ("DOUBLE", "12.5", "round:10", 10),
        ("DECIMAL(10,2)", "12.5", "round:10", 10),
        ("VARCHAR", "'12.5'", "round:10", "10"),
        # `date_shift` shifts a date as one and gives other values back as text.
        ("INT", "19900515", "date_shift:0", "1990-05-15"),
        ("DATE", "'1990-05-15'", "date_shift:0", date(1990, 5, 15)),
    ],
)
def test_a_masked_sql_column_alone_loads_after_a_page_of_nulls(
    tmp_path, sql_backend, column_type, value, algorithm, expected
):
    # Each page reaches the mask as its own Arrow table, and dlt refuses to put
    # pages of different types together.
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    _create_table(source, f"day {column_type}", f"(NULL), (NULL), ({value}), (NULL)")

    _load_table(
        source, dest, [f"day:{algorithm}"], sql_backend=sql_backend, page_size=2
    )

    with duckdb.connect(str(dest), read_only=True) as connection:
        days = connection.execute("SELECT day FROM main.t").fetchall()
    assert sorted(days, key=str) == sorted([(expected,)] + [(None,)] * 3, key=str)


@SQL_BACKENDS
def test_a_hashed_primary_key_merges_on_the_hash(tmp_path, sql_backend):
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    for rows in ("(1, 10), (2, 20)", "(2, 21), (3, 30)"):
        _create_table(source, "id INT PRIMARY KEY, v INT", rows)
        _load_table(
            source,
            dest,
            ["id:hash"],
            sql_backend=sql_backend,
            incremental_strategy="merge",
            primary_key=["id"],
        )

    types, loaded = _read_table(dest)
    assert types == {"id": "VARCHAR", "v": "BIGINT"}
    assert {row["id"]: row["v"] for row in loaded} == {
        _sha256(1): 10,
        _sha256(2): 21,
        _sha256(3): 30,
    }
    assert len(loaded) == 3


def test_a_type_given_with_columns_wins_over_the_mask(tmp_path):
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    _create_table(source, "id INT, day DATE", "(1, '1990-05-15')")

    _load_table(
        source, dest, ["day:month_year"], sql_backend="sqlalchemy", columns=["day:date"]
    )

    assert _read_table(dest) == (
        {"id": "BIGINT", "day": "DATE"},
        [{"id": 1, "day": date(1990, 5, 1)}],
    )


def test_a_type_given_with_columns_leaves_the_loader_its_own(tmp_path):
    # The loader reads the column by the resource's hint, which the user's type
    # decides; no reflected hint is put back in its place.
    source = tmp_path / "source.duckdb"
    _create_table(source, "price DECIMAL(10,2)", "")

    resource = SqlSourceRouter().dlt_source(
        f"duckdb:///{source}",
        "shop.t",
        sql_backend="pyarrow",
        sql_reflection_level="full_with_precision",
        page_size=10,
        mask=["price:hash"],
        column_types={"price": "decimal"},
    )

    assert resource.columns["price"]["data_type"] == "decimal"


def test_a_masked_query_table_takes_the_type_of_the_result(tmp_path):
    # A `query:` table is read through `sqlalchemy`, whichever backend is named.
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    _create_table(source, "id INT, day DATE", "(1, '1990-05-15')")

    _load_table(
        source,
        dest,
        ["day:year_only"],
        source_table="query:SELECT id, day FROM shop.t",
    )

    assert _read_table(dest) == (
        {"id": "BIGINT", "day": "BIGINT"},
        [{"id": 1, "day": 1990}],
    )


@SQL_BACKENDS
def test_a_table_loaded_before_the_mask_needs_a_full_refresh(tmp_path, sql_backend):
    # dlt does not change the type of an existing column, so the year does not fit.
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    _create_table(source, "id INT, day DATE", "(1, '1990-05-15')")
    unmasked = [{"id": 1, "day": date(1990, 5, 15)}]
    options = {"sql_backend": sql_backend, "incremental_strategy": "append"}
    _load_table(source, dest, None, **options)

    with pytest.raises(PipelineStepFailed):
        _load_table(source, dest, ["day:year_only"], **options)
    assert _read_table(dest) == ({"id": "BIGINT", "day": "DATE"}, unmasked)

    _load_table(source, dest, ["day:year_only"], full_refresh=True, **options)
    assert _read_table(dest) == (
        {"id": "BIGINT", "day": "BIGINT"},
        [{"id": 1, "day": 1990}],
    )


def test_a_masked_csv_column_takes_the_type_of_the_result(tmp_path):
    # A source that declares no column types: the result alone gives the type.
    source, dest = tmp_path / "source.csv", tmp_path / "dest.duckdb"
    source.write_text(
        "id,year,month,shifted,income,key\n1,1990-05-15,1990-05-15,1990-05-15,45000,7\n"
    )

    result = invoke_ingest_command(
        f"csv://{source}",
        "t",
        f"duckdb:///{dest}",
        "main.t",
        mask=[
            "year:year_only",
            "month:month_year",
            "shifted:date_shift:0",
            "income:range:10000",
            "key:hash",
        ],
        print_output=False,
    )

    assert result.exit_code == 0, result.output
    types, rows = _read_table(dest)
    del types["id"]
    assert types == {
        "year": "BIGINT",
        "month": "VARCHAR",
        "shifted": "VARCHAR",
        "income": "VARCHAR",
        "key": "VARCHAR",
    }
    assert {name: rows[0][name] for name in types} == {
        "year": 1990,
        "month": "1990-05",
        "shifted": "1990-05-15",
        "income": "40000-50000",
        "key": _sha256(7),
    }


def test_the_hints_of_a_masked_sql_column_drop_the_old_type(tmp_path):
    # A length or a precision kept from the source would cut off or refuse a hash.
    source = tmp_path / "source.duckdb"
    _create_table(
        source,
        "code VARCHAR(10) NOT NULL, price DECIMAL(10,2), made TIMESTAMP, "
        "plain DECIMAL(10,2)",
        "",
    )

    resource = SqlSourceRouter().dlt_source(
        f"duckdb:///{source}",
        "shop.t",
        sql_backend="pyarrow",
        sql_reflection_level="full_with_precision",
        page_size=10,
        mask=["code:hash", "price:hash", "made:year_only"],
    )

    assert resource.columns == {
        "code": {"name": "code", "nullable": False, "data_type": "text"},
        "price": {"name": "price", "nullable": True, "data_type": "text"},
        "made": {"name": "made", "nullable": True, "data_type": "bigint"},
        "plain": {
            "name": "plain",
            "nullable": True,
            "data_type": "decimal",
            "precision": 10,
            "scale": 2,
        },
    }


@SQL_BACKENDS
@pytest.mark.parametrize(
    ("column_type", "value", "kind"),
    [("TIME", "'10:30:00'", "a time"), ("BLOB", "'secret'::BLOB", "binary data")],
)
def test_random_on_a_sql_time_or_binary_column_fails_the_run(
    tmp_path, sql_backend, column_type, value, kind
):
    # `random` has no replacement of these kinds: the time would load as it
    # is, the binary value as its own text.
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    _create_table(source, f"id INT, d {column_type}", f"(1, {value})")

    with pytest.raises(PipelineStepFailed) as raised:
        _load_table(source, dest, ["d:random"], sql_backend=sql_backend)

    assert (
        f"Cannot mask column 'd': the mask does not apply to {kind} "
        "and would load it unmasked"
    ) in str(raised.value)
    with duckdb.connect(str(dest)) as connection:
        tables = connection.execute(
            "SELECT count(*) FROM information_schema.tables WHERE table_name = 't'"
        ).fetchone()
    assert tables == (0,)


@SQL_BACKENDS
@pytest.mark.parametrize("null_first", [True, False], ids=["null-first", "null-last"])
def test_random_loads_a_sql_decimal_column_over_several_pages(
    tmp_path, sql_backend, null_first
):
    # Each page needs another number of digits. The amounts are long enough that
    # `random` does not draw them again.
    amounts = ["1234567.89", "2345678.91", "123456789012.34", "99999999999999.99"]
    nulls = [None, None]
    values = nulls + amounts if null_first else amounts + nulls
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    rows = ", ".join(f"({i}, {value or 'NULL'})" for i, value in enumerate(values))
    _create_table(source, "id INT, amount DECIMAL(16,2)", rows)

    _load_table(source, dest, ["amount:random"], sql_backend=sql_backend, page_size=2)

    types, loaded = _read_table(dest)
    assert types["amount"] == "DECIMAL(16,2)"
    masked = [row["amount"] for row in loaded]
    assert [value is None for value in masked] == [value is None for value in values]
    assert not {Decimal(amount) for amount in amounts} & set(masked)


@SQL_BACKENDS
def test_a_short_text_column_masked_with_an_integer_loses_its_length(
    tmp_path, sql_backend
):
    # A `sequential` token grows with the rows: the hundredth does not fit
    # `VARCHAR(2)`, which PostgreSQL refuses. The column stays text. SQLite
    # reflects the length, which DuckDB drops.
    source = tmp_path / "source.sqlite"
    with closing(sqlite3.connect(source)) as connection:
        connection.execute(
            "CREATE TABLE t (token VARCHAR(2), score VARCHAR(1), born VARCHAR(10))"
        )

    resource = SqlSourceRouter().dlt_source(
        f"sqlite:///{source}",
        "t",
        sql_backend=sql_backend,
        sql_reflection_level="full_with_precision",
        page_size=10,
        mask=["token:sequential", "score:round:10", "born:year_only"],
    )

    assert resource.columns == {
        name: {"name": name, "nullable": True, "data_type": "text"}
        for name in ("token", "score", "born")
    }


@pytest.mark.parametrize(
    ("mask", "transform"),
    [
        (None, "day({column_name})"),
        ("day:month_year", "{column_name}"),
        ("day:date_shift:3", "day({column_name})"),
    ],
)
def test_athena_partitions_a_masked_sql_column_by_the_type_of_the_result(
    tmp_path, mask, transform
):
    source = tmp_path / "source.duckdb"
    _create_table(source, "id INT, day DATE", "")

    resource = SqlSourceRouter().dlt_source(
        f"duckdb:///{source}",
        "shop.t",
        sql_backend="pyarrow",
        sql_reflection_level="full",
        page_size=10,
        mask=[mask] if mask else None,
    )
    # As `run_ingest` does for `--partition-by`, before the Athena adapter.
    resource.apply_hints(columns={"day": {"name": "day", "partition": True}})
    apply_athena_hints(resource, "day")

    assert resource.compute_table_schema()["x-athena-partition"] == {"day": transform}


@pytest.mark.parametrize(
    "backend",
    [
        "sqlalchemy",
        "pyarrow",
        "connectorx",
        "adbcbridge",
        # Under an id the cross-OS jobs do not deselect.
        pytest.param("arrow_odbc", id="arrow-reader"),
    ],
)
def test_the_loader_of_every_backend_reads_masked_columns_as_reflected(
    monkeypatch, backend
):
    import sqlalchemy as sa

    if backend == "adbcbridge":
        pytest.importorskip("adbcbridge")
        from omniload.source.sql_database.adbcbridge import register

        register()
    if backend == "arrow_odbc":
        # Its import needs the driver manager's library, which building a loader does not.
        monkeypatch.setitem(sys.modules, "arrow_odbc", ModuleType("arrow_odbc"))
        from omniload.source.sql_database.arrow_odbc import register

        register()
    reflected: TTableSchemaColumns = {"day": {"name": "day", "data_type": "date"}}
    loader = reflected_columns_loader(backend, reflected)(
        sa.create_engine("sqlite://"),
        backend,
        sa.Table("t", sa.MetaData(), sa.Column("id", sa.Integer)),
        {
            "id": {"name": "id", "data_type": "bigint"},
            "day": {"name": "day", "data_type": "bigint"},
        },
        chunk_size=10,
        incremental=None,
        limit=None,
        query_adapter_callback=None,
    )

    assert loader.columns == {
        "id": {"name": "id", "data_type": "bigint"},
        "day": {"name": "day", "data_type": "date"},
    }


EXACT_NUMBERS = [
    # (value, parameter, `round`, `range`), each wrong through a float.
    (9007199254740993, 1, 9007199254740993, "9007199254740993-9007199254740994"),
    (-9007199254740993, 1, -9007199254740993, "-9007199254740993--9007199254740992"),
    (90071992547409935, 10, 90071992547409940, "90071992547409930-90071992547409940"),
    (90071992547409925, 10, 90071992547409920, "90071992547409920-90071992547409930"),
    (10**22 + 7, 5, 10**22 + 5, f"{10**22 + 5}-{10**22 + 10}"),
    (Decimal("4.99999999999999999999"), 5, 5, "0-5"),
    (Decimal("2.50000000000000000001"), 5, 5, "0-5"),
    (Decimal("-0.00000000000000000001"), -7, 0, "0--7"),
    (Decimal("90071992547409935.5"), -5, 90071992547409935, None),
    ("9007199254740993", 1, 9007199254740993, "9007199254740993-9007199254740994"),
    (" 9_007_199_254_740_993.0 ", 1, 9007199254740993, None),
    (np.int64(9007199254740993), 1, 9007199254740993, None),
]


@pytest.mark.parametrize(("value", "parameter", "rounded", "bracket"), EXACT_NUMBERS)
def test_round_and_range_keep_every_digit(value, parameter, rounded, bracket):
    engine = MaskingEngine()

    result = engine._round_number(value, parameter)
    assert (type(result), result) == (int, rounded)
    if bracket is not None:
        assert engine._range_mask(value, parameter) == bracket


@pytest.mark.parametrize("kind", [int, Decimal, str, float])
def test_round_and_range_treat_small_numbers_of_every_kind_alike(kind):
    # `round` of Python takes half to even, and a range starts at or below the number.
    engine = MaskingEngine()
    expected = {
        25: (20, "20-30"),
        35: (40, "30-40"),
        -25: (-20, "-30--20"),
        -35: (-40, "-40--30"),
        -1: (0, "-10-0"),
        0: (0, "0-10"),
        10: (10, "10-20"),
    }
    for value, (rounded, bracket) in expected.items():
        result = engine._round_number(kind(value), 10)
        assert (type(result), result) == (int, rounded)
        assert engine._range_mask(kind(value), 10) == bracket
    if kind is not int:
        assert engine._round_number(kind("2.5"), 1) == 2
        assert engine._range_mask(kind("-2.5"), 1) == "-3--2"


def test_round_and_range_calculate_a_float_as_a_float():
    engine = MaskingEngine()

    assert engine._round_number(9007199254740993.0, 1) == 9007199254740992
    assert engine._round_number(1.1e22, 3) == round(1.1e22 / 3) * 3
    assert (
        engine._range_mask(1e22, 3) == f"{int(1e22 // 3) * 3}-{int(1e22 // 3) * 3 + 3}"
    )


@pytest.mark.parametrize("algorithm", ["round:10", "range:10", "noise:0.1"])
@pytest.mark.parametrize(
    ("value", "digits"),
    [
        ("secret-1234567", "1234567"),
        ("12345678901234567890x", "12345678901234567890"),
        (int("1234567" * 60), "1234567"),
    ],
    ids=["text", "digits-and-text", "too-large"],
)
def test_a_number_a_mask_cannot_read_fails_without_naming_it(algorithm, value, digits):
    # An error that a mask raises itself and one that Python raises for it.
    with pytest.raises(ValueError) as raised:
        create_masking_mapper([f"v:{algorithm}"])({"v": value})

    error: BaseException | None = raised.value
    while error is not None:
        assert digits not in str(error)
        error = error.__cause__ or error.__context__


def test_a_number_outside_the_range_of_a_float_is_not_written_out():
    # Written out, each of these takes a gigabyte or more. The large ones failed the
    # run as infinity does, and the small ones counted as zero.
    engine = MaskingEngine()
    for value in ("1e999999999", Decimal("1E+999999999"), Decimal("Infinity"), "inf"):
        with pytest.raises(OverflowError):
            engine._round_number(value, 10)
        with pytest.raises(ValueError):
            engine._range_mask(value, 10)
    for value in ("1e-999999999", Decimal("1E-999999999"), Decimal("0E+999999999")):
        assert engine._round_number(value, 10) == 0
        assert engine._range_mask(value, 10) == "0-10"
        if isinstance(value, Decimal):
            assert (engine._add_noise(value, 0.1) != value) is bool(value)


@pytest.mark.parametrize(
    "value",
    [
        "100.50",
        "-7.00",
        "0.05",
        "7",
        "1E+3",
        "12345678901234567890123456789012345.678",
        # Below the smallest float.
        "1.234567890123E-400",
    ],
)
def test_noise_gives_a_decimal_with_the_scale_of_the_value(value):
    number = Decimal(value)
    scale = max(-int(number.as_tuple().exponent), 0)
    mask = MaskingEngine().get_masking_function("noise", "0.2")

    results = [mask(number) for _ in range(200)]

    # Noise smaller than the last decimal moves the value by one of it.
    last = Decimal((0, (1,), -scale))
    limit = abs(number) * Decimal("0.2000001") + last
    for result in results:
        assert type(result) is Decimal
        assert result.as_tuple().exponent == -scale
        assert 0 < abs(result - number) <= limit
    assert len(set(results)) > 1
    if abs(number) > 10 * last:
        # More than the one unit up or down that replaces rounded noise.
        assert len(set(results)) > 2


@pytest.mark.parametrize("value", ["1", "-4", "0.04", "0.01"])
def test_noise_moves_a_decimal_too_small_for_it(value):
    # A tenth of these rounds to nothing, which would load the value as it is.
    number = Decimal(value)
    last = Decimal((0, (1,), int(number.as_tuple().exponent)))
    mask = MaskingEngine().get_masking_function("noise")

    assert {mask(number) for _ in range(200)} == {number - last, number + last}
    # Without noise there is nothing to add.
    assert MaskingEngine()._add_noise(number, 0) == number


def test_noise_of_other_numbers_keeps_their_kind():
    engine = MaskingEngine()

    # Noise is a share of the number, so a zero has none.
    for zero in (Decimal("0.00"), Decimal(0), 0, 0.0):
        result = engine._add_noise(zero, 0.5)
        assert (type(result), result) == (type(zero), 0)
    assert type(engine._add_noise(np.int64(100), 0.1)) is int
    assert type(engine._add_noise("12.5", 0.1)) is float
    # As for a float: infinity without noise is no number.
    assert math.isnan(engine._add_noise(Decimal("Infinity"), 0))
    assert engine._add_noise(Decimal("NaN"), 0.1).is_nan()


TEXT_MASKS = ["partial:1", "first_letter", "email", "phone", "credit_card", "ssn"]


@pytest.mark.parametrize("algorithm", [*TEXT_MASKS, "stars"])
def test_a_text_mask_masks_a_zero_and_false_like_any_other_value(algorithm):
    mask = create_masking_mapper([f"v:{algorithm}"])
    for zero, other in (
        (0, 7),
        (0.0, 7.5),
        (-0.0, -7.5),
        (Decimal("0.00"), Decimal("7.25")),
        (Decimal(0), Decimal(7)),
        (np.int64(0), np.int64(7)),
        (False, "False"),
    ):
        masked, expected = mask({"v": zero})["v"], mask({"v": other})["v"]
        # The digit that `first_letter` and `partial` show is the value's own.
        assert masked == expected.replace("7", "0").replace("5", "0")
        assert type(masked) is str
        if algorithm != "first_letter":
            assert masked != str(zero)


@pytest.mark.parametrize("algorithm", TEXT_MASKS)
def test_a_text_mask_hands_null_and_empty_values_back(algorithm):
    mask = MaskingEngine().get_masking_function(*algorithm.split(":"))

    for empty in (None, "", b"", [], {}):
        assert mask(empty) is empty


def test_stars_gives_an_empty_text_for_null_and_empty_values_only():
    mask = MaskingEngine().get_masking_function("stars")

    assert [mask(value) for value in (None, "", b"", [])] == [""] * 4
    assert [mask(value) for value in (0, False, "ab")] == ["*", "*****", "**"]


@SQL_BACKENDS
def test_numeric_masks_load_exact_numbers_from_sql(tmp_path, sql_backend):
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    large = 9007199254740993
    _create_table(
        source,
        "id INT, n BIGINT, bracket BIGINT, d DECIMAL(38,0), f DECIMAL(38,18), t VARCHAR",
        f"(1, {large}, {large}, {large}, 2.500000000000000001, '{large}'), "
        f"(2, -{large}, -{large}, -{large}, -2.500000000000000001, NULL)",
    )

    masks = ["n:round:1", "bracket:range:1", "d:round:1", "f:round:1", "t:round:1"]
    _load_table(source, dest, masks, sql_backend=sql_backend)

    types, rows = _read_table(dest)
    assert types["d"] == "DECIMAL(38,0)"
    assert types["f"] == "DECIMAL(38,18)"
    assert rows == [
        {
            "id": 1,
            "n": large,
            "bracket": f"{large}-{large + 1}",
            "d": large,
            "f": 3,
            "t": str(large),
        },
        {
            "id": 2,
            "n": -large,
            "bracket": f"-{large}--{large - 1}",
            "d": -large,
            "f": -3,
            "t": None,
        },
    ]


@SQL_BACKENDS
def test_noise_loads_a_sql_decimal_column(tmp_path, sql_backend):
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    amounts = ["0.02", "99999.99", "-1234567.89", "0.00", "NULL"]
    rows = ", ".join(f"({i}, {value}, {value})" for i, value in enumerate(amounts))
    _create_table(source, "id INT, amount DECIMAL(10,2), plain DECIMAL(10,2)", rows)

    # One page with values, then one with a NULL.
    _load_table(
        source, dest, ["amount:noise:0.2"], sql_backend=sql_backend, page_size=4
    )

    types, loaded = _read_table(dest)
    assert types["amount"] == "DECIMAL(10,2)"
    *numbers, zero, null = loaded
    for row in numbers:
        distance = abs(row["amount"] - row["plain"])
        assert 0 < distance <= abs(row["plain"]) * Decimal("0.2") + Decimal("0.01")
    assert zero["amount"] == 0
    assert null["amount"] is None


@SQL_BACKENDS
def test_noise_past_the_precision_of_a_sql_column_fails_the_run(tmp_path, sql_backend):
    # No smaller number takes its place, and the message does not hold the value.
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    _create_table(source, "id INT, v DECIMAL(3,2)", "(1, 9.97)")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("omniload.codec.masking.random.uniform", lambda low, high: high)
        with pytest.raises(PipelineStepFailed) as raised:
            _load_table(source, dest, ["v:noise:0.1"], sql_backend=sql_backend)

    assert "9.97" not in str(raised.value)


@SQL_BACKENDS
@pytest.mark.parametrize("algorithm", [*TEXT_MASKS, "stars"])
def test_a_text_mask_masks_the_zeros_of_a_sql_column(tmp_path, sql_backend, algorithm):
    # Through `sqlalchemy` a zero loaded as it was, and beside other values it failed
    # the load through `pyarrow`.
    source, dest = tmp_path / "source.duckdb", tmp_path / "dest.duckdb"
    _create_table(
        source,
        "id INT, n INT, amount DECIMAL(10,2), ratio DOUBLE, flag BOOLEAN, t VARCHAR",
        "(1, 0, 0, 0, false, ''), (2, 7777, 777.77, 77.7, true, 'text'), "
        "(3, NULL, NULL, NULL, NULL, NULL)",
    )

    columns = ("n", "amount", "ratio", "flag", "t")
    masks = [f"{name}:{algorithm}" for name in columns]
    _load_table(source, dest, masks, sql_backend=sql_backend)

    types, (zeros, _, nulls) = _read_table(dest)
    assert {types[name] for name in columns} == {"VARCHAR"}
    mask = MaskingEngine().get_masking_function(*algorithm.split(":"))
    assert zeros == {
        "id": 1,
        "n": mask("0"),
        "amount": mask("0.00"),
        "ratio": mask("0.0"),
        "flag": mask("False"),
        "t": "",
    }
    empty = "" if algorithm == "stars" else None
    assert nulls == {"id": 3, **dict.fromkeys(columns, empty)}


@pytest.mark.parametrize("reader", ["", "#use_pyarrow=true"], ids=["rows", "arrow"])
def test_masks_read_the_numbers_of_a_parquet_file_exactly(tmp_path, reader):
    source, dest = tmp_path / "source.parquet", tmp_path / "dest.duckdb"
    amounts = [Decimal("9007199254740993.00"), Decimal("0.00"), None]
    columns = {
        name: pa.array(amounts, pa.decimal128(20, 2))
        for name in ("rounded", "bracket", "noisy", "stars")
    }
    pa.parquet.write_table(pa.table({"id": [1, 2, 3], **columns}), source)

    run_ingest(
        source_uri=f"file://{source}{reader}",
        source_table="rows",
        dest_uri=f"duckdb:///{dest}",
        dest_table="main.t",
        mask=["rounded:round:1", "bracket:range:1", "noisy:noise:0.1", "stars:partial"],
        progress="log",
    )

    types, (large, zero, null) = _read_table(dest)
    assert types["rounded"] == "BIGINT"
    assert types["noisy"].startswith("DECIMAL")
    assert large["rounded"] == 9007199254740993
    assert large["bracket"] == "9007199254740993-9007199254740994"
    assert large["stars"] == "90***************00"
    noise = zero.pop("noisy")
    assert noise == 0
    assert zero == {"id": 2, "rounded": 0, "bracket": "0-1", "stars": "****"}
    assert set(null.values()) == {3, None}


def test_the_declared_result_of_each_algorithm_is_what_it_returns():
    samples = {
        "credit_card": "4111111111111111",
        "date_shift": 19900515,
        "month_year": date(1990, 5, 15),
        "round": 34,
        "range": 34,
        "year_only": date(1990, 5, 15),
    }
    python_types = {"text": str, "bigint": int}

    for algorithm, result in RESULT_DATA_TYPES.items():
        mask = MaskingEngine().get_masking_function(algorithm)
        returned = mask(samples.get(algorithm, "value"))
        assert type(returned) is python_types[result.data_type], algorithm


def test_masked_column_hints_follow_the_last_mask_on_a_column():
    columns = {
        "day": {"name": "day", "data_type": "date"},
        "untyped": {"name": "untyped"},
    }

    assert masked_column_hints(columns, ["day:year_only", "day:HASH"]) == {
        "day": {"name": "day", "data_type": "text"}
    }
    for masks in (
        ["day:hash", "day:date_shift:3"],
        ["day:random"],
        ["untyped:hash"],
        ["absent:hash"],
    ):
        assert masked_column_hints(columns, masks) == {}


def test_masked_column_hints_keep_a_type_that_holds_the_result():
    def hints(data_type, mask, **declared):
        column = {"name": "v", "data_type": data_type, **declared}
        return masked_column_hints({"v": column}, [f"v:{mask}"])

    for data_type in ("bigint", "decimal", "double", "text", "wei"):
        assert hints(data_type, "round") == {}, data_type
    for data_type, value in (("date", "1900-01-01"), ("bigint", "0"), ("bool", "0")):
        assert hints(data_type, f"fixed:{value}") == {}, data_type
    # A length a hash would not fit in, and a fixed value the type cannot read.
    assert hints("text", "hash", precision=10) == {
        "v": {"name": "v", "data_type": "text"}
    }
    assert hints("text", "partial:1", precision=10) == {
        "v": {"name": "v", "data_type": "text"}
    }
    assert hints("date", "fixed") == {"v": {"name": "v", "data_type": "text"}}
    assert hints("text", "fixed:ABC", precision=10) == {}
    # Nor is an integer sure to fit one: a `sequential` token grows with the rows.
    for mask in ("year_only", "sequential", "round:10"):
        assert hints("text", mask, precision=2) == {
            "v": {"name": "v", "data_type": "text"}
        }, mask
    assert hints("text", "fixed:ABCDEFGHIJK", precision=10) == {
        "v": {"name": "v", "data_type": "text"}
    }
    assert hints("binary", "fixed:YWJj") == {"v": {"name": "v", "data_type": "text"}}
    assert hints("bigint", "round") == {}
    assert hints("bool", "round") == {"v": {"name": "v", "data_type": "bigint"}}


if __name__ == "__main__":
    unittest.main()
