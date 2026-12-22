"""Factory scheme parsing edge cases."""

import pytest

from omniload.core.factory import parse_scheme_from_uri


def test_parse_scheme_refuses_a_uri_without_one():
    with pytest.raises(ValueError, match="Could not parse scheme"):
        parse_scheme_from_uri("no-scheme")


def test_parse_scheme_falls_back_to_the_prefix_before_the_separator():
    assert parse_scheme_from_uri("oracle+cx_oracle://user:pw@host") == (
        "oracle+cx_oracle"
    )
