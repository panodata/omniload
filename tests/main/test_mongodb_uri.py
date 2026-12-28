"""The TLS options of a MongoDB URI, in the form that pymongo reads."""

import pytest
from pymongo.uri_parser import parse_uri

from omniload import ValidationError
from omniload.source.mongodb.uri import readable_tls_options

SWITCHES = ["tls", "ssl"]
CHECKS = [
    "tlsInsecure",
    "tlsAllowInvalidCertificates",
    "tlsAllowInvalidHostnames",
    "tlsDisableOCSPEndpointCheck",
]
FILES = [
    "tlsCAFile",
    "tlsCertificateKeyFile",
    "tlsCertificateKeyFilePassword",
    "tlsCRLFile",
]


def _refused(uri):
    with pytest.raises(ValidationError) as excinfo:
        readable_tls_options(uri, side="source")
    return str(excinfo.value)


@pytest.mark.parametrize(
    "uri",
    [
        "mongodb://h",
        "mongodb://h/",
        "mongodb://h/?",
        "mongodb://h?tls=true",
        "mongodb://h/?tls=false",
        "mongodb://h/?ssl=true",
        "mongodb://h/?tls=true&ssl=true",
        # pymongo reads names without regard to case.
        "mongodb://h/?TLS=true",
        "mongodb://h/?tlsinsecure=true&tls=true",
        "mongodb://h/?tlsAllowInvalidCertificates=false",
        "mongodb+srv://h/?tls=true",
        "mongodb+srv://h/?tls=false",
        "mongodb+srv://h/?ssl=false&retryWrites=true",
        # Without `&` and `;`, pymongo splits the options at whitespace.
        "mongodb://h/? tls=true",
        "mongodb://h/?tls=true\n",
        "mongodb://h/?w=1 tls=true",
        # Not options: these are in the login, the database, and another value.
        "mongodb://u;tls=x:p&tls=y@h/?w=1",
        "mongodb://h/db?appName=tls",
        "mongodb://h/mytls=x",
        "mongodb://h/s\u017fl=true",
    ],
)
def test_a_uri_that_pymongo_reads_right_stays_as_it_is(uri):
    assert readable_tls_options(uri, side="source") == uri


@pytest.mark.parametrize("name", [*SWITCHES, "TLS", "Ssl"])
@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("True", "true"),
        ("TRUE", "true"),
        ("1", "true"),
        ("yes", "true"),
        ("%74rue", "true"),
        ("False", "false"),
        ("0", "false"),
        ("NO", "false"),
    ],
)
def test_a_known_value_is_written_as_pymongo_reads_it(name, value, expected):
    uri = readable_tls_options(f"mongodb://h/?{name}={value}", side="source")

    assert uri == f"mongodb://h/?{name}={expected}"
    assert parse_uri(uri)["options"] == {"tls": expected == "true"}


@pytest.mark.parametrize("separator", ["&", ";"])
def test_the_rest_of_the_uri_keeps_every_character(separator):
    before = "mongodb://us%2Fer:p%3Fw%2Bd%40@h1:27017,h2:27018/db"
    first = "readPreferenceTags=dc:ny,rack:1", "readPreferenceTags="
    last = "authMechanismProperties=X:a%2Cb", "w=majority#", "appName=a+b%20c"

    def uri(tls):
        return f"{before}?{separator.join((*first, tls, *last))}"

    assert readable_tls_options(uri("tls=1"), side="source") == uri("tls=true")


@pytest.mark.parametrize("space", [" ", "\t", "\n", "\r\n", "  ", "\xa0"])
@pytest.mark.parametrize("option", ["tls=True", "tls=1", "tls=yes", "ssl=True"])
def test_an_option_after_whitespace_is_read(space, option):
    given = f"mongodb://h/?w=1{space}{option}{space}appName=a"

    uri = readable_tls_options(given, side="source")

    name = option.partition("=")[0]
    assert uri == f"mongodb://h/?w=1{space}{name}=true{space}appName=a"
    assert parse_uri(uri)["options"] == {"w": 1, "tls": True, "appname": "a"}


def test_tls_and_ssl_are_both_read():
    uri = readable_tls_options("mongodb://h/?tls=1&w=1&ssl=yes", side="source")

    assert uri == "mongodb://h/?tls=true&w=1&ssl=true"
    assert parse_uri(uri)["options"]["tls"] is True


@pytest.mark.parametrize("name", SWITCHES)
@pytest.mark.parametrize("scheme", ["mongodb", "mongodb+srv"])
@pytest.mark.parametrize(
    ("option", "shown"),
    [
        ("=on", "'on'"),
        ("=tru", "'tru'"),
        ("=", "''"),
        ("", "''"),
        ("=true%20", "'true '"),
        # `urlsplit` hides these from the query, and pymongo does not.
        ("=true#x", "'true#x'"),
        ("=tr\nue", "'tr'"),
    ],
)
def test_any_other_value_is_refused(scheme, name, option, shown):
    assert _refused(f"{scheme}://h/?{name}{option}") == (
        f"The source URI's '{name}' is {shown}, "
        "which is not one of true, 1, yes, false, 0, no."
    )


@pytest.mark.parametrize(
    "query", ["w=1;tls=tru", "w=1#&tls=tru", "w=1&TLS=tru", "w=1 tls=tru"]
)
def test_an_option_is_found_where_pymongo_finds_it(query):
    assert "'tls' is 'tru'" in _refused(f"mongodb://h/?{query}")


@pytest.mark.parametrize("name", CHECKS)
@pytest.mark.parametrize("value", ["True", "False", "1", "0", "yes", ""])
def test_an_option_of_the_certificate_check_takes_only_true_and_false(name, value):
    # Dropped, `false` would no longer turn TLS on. Read as true, `1` would turn off a
    # check that is on today.
    assert _refused(f"mongodb://h/?{name}={value}") == (
        f"The source URI's '{name}' is {value!r}, which is not one of true, false."
    )


@pytest.mark.parametrize(
    "query",
    [
        "tls=true&tls=false",
        "tls=true&tls=true",
        "tls=true&TLS=false",
        "tls=true tls=false",
    ],
)
def test_a_repeated_option_is_refused(query):
    assert _refused(f"mongodb://h/?{query}") == (
        "The source URI gives 'tls' more than once."
    )


@pytest.mark.parametrize(
    "name",
    [
        "%20tls",
        "+tls",
        "tls+",
        "%74ls",
        "w=1& tls",
        "w=1&w tls",
        "?tls",
        "w=1&?tls",
        "w=1&/?tls",
        "w=1 ?tls",
        "/tls",
        "w=1&/tls",
        "w=1&,tls",
        # A zero-width space, as copied from a web page.
        "w=1&\u200btls",
        "tls\u200b",
        "1tls",
        "tls%26w",
        "w=1&tls w",
        "w%3D1%26tls%3Dtrue%26appName",
    ],
)
def test_a_name_that_pymongo_does_not_know_is_refused(name):
    assert _refused(f"mongodb://h/?{name}=true") == (
        "The source URI must write 'tls' without spaces, escapes, "
        "or other characters next to it."
    )


@pytest.mark.parametrize("name", [*SWITCHES, "TLS", "tlsInsecure", "tlsCAFile"])
@pytest.mark.parametrize(
    "path",
    [
        "{}=true",
        "&{}=true",
        "db&{}=true",
        "db;{}=1",
        "db:{}=yes",
        "1{}2=yes",
        "#{}=true",
        "&\u200b{}\u200b=1",
        "&w=1\n{}=1",
        "db&{}=1?w=1",
        "db&{}=1?tlsInsecure=true",
        "{}%3Dtrue",
        "db%3F{}=true",
        "db%26{}%3D1",
    ],
)
def test_an_option_in_the_database_name_is_refused(name, path):
    # pymongo takes all of it as the name of the database.
    message = _refused(f"mongodb://user:s3cret@h/{path.format(name)}")

    shown = name.lower() if name == "TLS" else name
    assert message == (
        f"The source URI gives '{shown}' before the '?' that starts the options."
    )


@pytest.mark.parametrize(
    "path", ["%74ls=true", "%74ls%3Dtrue", "t%6Cs=1", "%54%4C%53=true", "db%3F%74ls=1"]
)
def test_an_escaped_option_in_the_database_name_is_refused(path):
    # pymongo decodes the name of the database.
    assert _refused(f"mongodb://h/{path}") == (
        "The source URI gives 'tls' before the '?' that starts the options."
    )


@pytest.mark.parametrize("option", ["tls=true", "ssl=true", "w=1&tls=false"])
def test_a_database_name_may_look_like_an_option(option):
    # The options say whether to use TLS, so nothing got lost.
    uri = f"mongodb://h/db&tls=true?{option}"

    assert readable_tls_options(uri, side="source") == uri


@pytest.mark.parametrize("name", FILES)
def test_an_option_that_names_a_file_must_be_readable(name):
    # Each of these turns TLS on, so a dropped one can connect without TLS.
    uri = f"mongodb://h/?{name}=/a%20b.pem&{name}=/c.pem"

    assert readable_tls_options(uri, side="source") == uri
    assert f"must write '{name}'" in _refused(f"mongodb://h/??{name}=/a.pem")


@pytest.mark.parametrize("name", SWITCHES)
@pytest.mark.parametrize("value", ["False", "0", "no"])
def test_only_false_turns_off_the_tls_of_an_srv_uri(name, value):
    # pymongo drops the option, which leaves TLS on.
    assert _refused(f"mongodb+srv://h/?{name}={value}") == (
        f"The source URI must write '{name}=false' to turn off the TLS that "
        "mongodb+srv:// uses by default."
    )


@pytest.mark.parametrize(
    "uri",
    [
        "mongodb://user:12?tls=s3cret@h/",
        "mongodb://user:12?tls=s3&cret@h/",
        "mongodb://user:12?tlsInsecure=s3cret@h/",
        # The wrong separator, so the value holds the next option.
        "mongodb://h/?tls=true;tlsCertificateKeyFilePassword=s3cret&w=1",
        "mongodb://h/?tlsInsecure=true,proxyPassword=s3cret",
    ],
)
def test_a_password_in_the_value_is_not_shown(uri):
    message = _refused(uri)

    assert "is not one of true" in message
    for secret in ("user", "s3", "cret", "tru@", "'tru'"):
        assert secret not in message


def test_a_second_question_mark_shows_no_part_of_a_password():
    message = _refused("mongodb://user:s3?cret@h/?tls=true")

    assert "or other characters next to it" in message
    for secret in ("user", "s3", "cret"):
        assert secret not in message
