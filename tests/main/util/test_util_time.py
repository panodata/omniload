"""Time compatibility helpers."""

import datetime
import struct

from omniload.util.time import handle_datetimeoffset, isotime


def test_isotime_formats_a_datetime_and_passes_none_through():
    value = datetime.datetime(2026, 1, 2, 3, 4, 5)

    assert isotime(value) == "2026-01-02T03:04:05"
    assert isotime(None) is None


def test_handle_datetimeoffset_unpacks_sql_server_offset():
    raw = struct.pack("<6hI2h", 2017, 3, 16, 10, 35, 18, 500_000_000, -6, 0)

    parsed = handle_datetimeoffset(raw)

    assert parsed == datetime.datetime(
        2017,
        3,
        16,
        10,
        35,
        18,
        500_000,
        tzinfo=datetime.timezone(datetime.timedelta(hours=-6)),
    )
