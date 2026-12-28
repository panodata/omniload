"""Yes-or-no options in the query string of a connector URI."""

import pytest

from omniload import ValidationError
from omniload.util.uri import boolean_option


@pytest.mark.parametrize("default", [True, False])
@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("true", True),
        ("True", True),
        ("TRUE", True),
        ("1", True),
        ("yes", True),
        ("YES", True),
        ("false", False),
        ("False", False),
        ("0", False),
        ("no", False),
        ("No", False),
    ],
)
def test_known_values_do_not_depend_on_the_default(value, expected, default):
    query = f"network=external&ssl={value}"
    assert (
        boolean_option(
            f"db://u:s3cret@h?{query}", "ssl", default=default, side="source"
        )
        is expected
    )


@pytest.mark.parametrize("default", [True, False])
@pytest.mark.parametrize("query", ["", "network=external", "ssl_mode=maybe"])
def test_an_absent_option_takes_the_default(query, default):
    assert (
        boolean_option(
            f"db://u:s3cret@h?{query}", "ssl", default=default, side="source"
        )
        is default
    )


@pytest.mark.parametrize("default", [True, False])
@pytest.mark.parametrize(
    ("query", "shown"),
    [
        ("ssl=on", "'on'"),
        ("ssl=off", "'off'"),
        ("ssl=tru", "'tru'"),
        ("ssl=2", "'2'"),
        # Blank values, which `parse_qs` drops, are a given option without an answer.
        ("ssl=", "''"),
        ("ssl", "''"),
        # Spaces are not trimmed; the quotes in the message show them.
        ("ssl=%20true", "' true'"),
        ("ssl=true+", "'true '"),
    ],
)
def test_any_other_value_is_refused(query, shown, default):
    with pytest.raises(ValidationError) as excinfo:
        boolean_option(
            f"db://u:s3cret@h?{query}", "ssl", default=default, side="source"
        )

    assert str(excinfo.value) == (
        f"The source URI's 'ssl' is {shown}, "
        "which is not one of true, 1, yes, false, 0, no."
    )


@pytest.mark.parametrize(
    "query", ["ssl=false&ssl=true", "ssl=true&ssl=true", "ssl=&ssl=true", "SSL=1&ssl=0"]
)
def test_a_repeated_option_is_refused(query):
    with pytest.raises(
        ValidationError, match="gives 'ssl' more than once.* true, 1, yes, false, 0, no"
    ):
        boolean_option(
            f"db://u:s3cret@h?{query}", "ssl", default=False, side="destination"
        )


# The last one can be the rest of a password, so the message shows no name as written.
@pytest.mark.parametrize(
    "uri",
    [
        "db://h?SSL=true",
        "db://h?%20ssl=true",
        "db://h?ssl%20=true",
        "db://u:1? SsL =p@h",
    ],
)
def test_a_name_in_another_case_or_with_spaces_is_refused(uri):
    with pytest.raises(ValidationError) as excinfo:
        boolean_option(uri, "ssl", default=False, side="source")

    assert str(excinfo.value) == (
        "The source URI must write 'ssl' in lower case and without spaces."
    )


@pytest.mark.parametrize(
    "uri",
    [
        "db://user:12?ssl=s3cret@localhost",
        "db://user:12?ssl=s3&cret@localhost",
        "db://user:12?ssl=s3#cret@localhost",
        "db://user:1/2?ssl=s3cret@localhost/bucket",
        # The wrong separator, so the value holds the next option.
        "db://localhost?ssl=true;password=s3cret",
    ],
)
def test_a_password_in_the_value_is_not_shown(uri):
    with pytest.raises(ValidationError) as excinfo:
        boolean_option(uri, "ssl", default=False, side="source")

    assert str(excinfo.value) == (
        "The source URI's 'ssl' is not one of true, 1, yes, false, 0, no."
    )
