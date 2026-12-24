"""An unknown value of a URI's TLS option must not connect without TLS."""

import pytest

pytest.importorskip("elasticsearch")
pytest.importorskip("couchbase")

import omniload.source.couchbase.adapter as couchbase_adapter  # noqa: E402
import omniload.source.elasticsearch.adapter as source_adapter  # noqa: E402
import omniload.target.elasticsearch.adapter as target_adapter  # noqa: E402
from omniload import ValidationError, run_ingest  # noqa: E402
from omniload.source.couchbase.api import CouchbaseSource  # noqa: E402
from omniload.source.elasticsearch.api import ElasticsearchSource  # noqa: E402

TRUE_VALUES = ["true", "TRUE", "1", "yes"]
FALSE_VALUES = ["false", "False", "0", "no"]
REFUSED_VALUES = ["on", "off", "tru", "", "true%20"]


class Connected(Exception):
    """Raised in place of opening a connection."""


@pytest.fixture
def clients(monkeypatch):
    """Record what each client is given, and stop there."""
    calls = []

    def connect(*args, **kwargs):
        calls.append((args, kwargs))
        raise Connected

    monkeypatch.setattr(source_adapter, "Elasticsearch", connect)
    monkeypatch.setattr(target_adapter, "Elasticsearch", connect)
    monkeypatch.setattr(couchbase_adapter, "client_from_credentials", connect)
    return calls


def _elasticsearch_source(clients, query):
    with pytest.raises(Connected):
        ElasticsearchSource().dlt_source(
            f"elasticsearch://elastic:s3cret@localhost:9200{query}", "people"
        )
    [((url,), kwargs)] = clients
    return url, kwargs["verify_certs"]


def _elasticsearch_destination(clients, query):
    uri = f"elasticsearch://elastic:s3cret@localhost:9200{query}"
    destination = target_adapter.elasticsearch_insert(connection_string=uri)
    with pytest.raises(Connected):
        destination.config_params["destination_callable"]([], {"name": "people"}, uri)
    [(_, kwargs)] = clients
    return kwargs["hosts"]


def _couchbase_source(clients, uri):
    with pytest.raises(Connected):
        list(CouchbaseSource().dlt_source(uri, "bucket.scope.collection"))
    [((connection_string, *_), _)] = clients
    return connection_string


@pytest.mark.parametrize(
    ("query", "scheme"),
    [
        ("", "https"),
        *((f"?secure={value}", "https") for value in TRUE_VALUES),
        *((f"?secure={value}", "http") for value in FALSE_VALUES),
    ],
)
def test_elasticsearch_secure_selects_the_scheme(clients, query, scheme):
    url, verify_certs = _elasticsearch_source(clients, query)
    assert url == f"{scheme}://elastic:s3cret@localhost:9200"
    assert verify_certs is True

    clients.clear()
    assert _elasticsearch_destination(clients, query) == [
        f"{scheme}://elastic:s3cret@localhost:9200"
    ]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        *((value, True) for value in TRUE_VALUES),
        *((value, False) for value in FALSE_VALUES),
    ],
)
def test_elasticsearch_source_verify_certs(clients, value, expected):
    url, verify_certs = _elasticsearch_source(clients, f"?verify_certs={value}")
    assert url.startswith("https://")
    assert verify_certs is expected


@pytest.mark.parametrize(
    ("uri", "scheme"),
    [
        ("couchbase://admin:s3cret@localhost", "couchbase"),
        *(
            (f"couchbase://admin:s3cret@localhost?ssl={value}", "couchbases")
            for value in TRUE_VALUES
        ),
        *(
            (f"couchbase://admin:s3cret@localhost?ssl={value}", "couchbase")
            for value in FALSE_VALUES
        ),
        # The scheme asks for TLS on its own, and `ssl` does not take that back.
        ("couchbases://admin:s3cret@localhost", "couchbases"),
        ("couchbases://admin:s3cret@localhost?ssl=false", "couchbases"),
    ],
)
def test_couchbase_ssl_selects_the_scheme(clients, uri, scheme):
    assert _couchbase_source(clients, uri) == f"{scheme}://localhost"


@pytest.mark.parametrize("value", REFUSED_VALUES)
@pytest.mark.parametrize(
    ("uri", "option"),
    [
        ("elasticsearch://elastic:s3cret@localhost:9200", "secure"),
        ("elasticsearch://elastic:s3cret@localhost:9200", "verify_certs"),
        ("couchbase://elastic:s3cret@localhost", "ssl"),
    ],
)
def test_a_source_refuses_any_other_value_before_connecting(
    tmp_path, clients, uri, option, value
):
    with pytest.raises(ValidationError, match=f"source URI's '{option}'") as excinfo:
        run_ingest(
            source_uri=f"{uri}?{option}={value}",
            source_table="bucket.scope.collection",
            dest_uri=f"duckdb:///{tmp_path / 'out.duckdb'}",
            dest_table="main.people",
        )

    assert clients == []
    message = str(excinfo.value)
    assert "true, 1, yes, false, 0, no" in message
    for secret in ("elastic", "s3cret", "localhost"):
        assert secret not in message


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize("value", REFUSED_VALUES)
def test_the_destination_refuses_any_other_value_before_the_source_is_read(
    clients, value, dry_run
):
    # The file does not exist: reading the source first would report that instead.
    with pytest.raises(ValidationError, match="destination URI's 'secure'") as excinfo:
        run_ingest(
            source_uri="csv:///does/not/exist.csv",
            source_table="people",
            dest_uri=f"elasticsearch://elastic:s3cret@localhost:9200?secure={value}",
            dest_table="people",
            dry_run=dry_run,
        )

    assert clients == []
    message = str(excinfo.value)
    assert "true, 1, yes, false, 0, no" in message
    for secret in ("elastic", "s3cret", "localhost"):
        assert secret not in message


@pytest.mark.parametrize("value", REFUSED_VALUES)
def test_the_elasticsearch_sink_refuses_any_other_value_itself(clients, value):
    uri = f"elasticsearch://elastic:s3cret@localhost:9200?secure={value}"
    destination = target_adapter.elasticsearch_insert(connection_string=uri)

    with pytest.raises(ValidationError, match="destination URI's 'secure'"):
        destination.config_params["destination_callable"]([], {"name": "people"}, uri)

    assert clients == []


@pytest.mark.parametrize(
    ("scheme", "option", "message"),
    [
        ("elasticsearch", "secure", "source URI's 'secure'"),
        # Without an `@` before the `?`, there is no username to connect with.
        ("couchbase", "ssl", "Username and password must be provided"),
    ],
)
def test_a_source_password_cut_by_a_question_mark_is_not_shown(
    tmp_path, clients, scheme, option, message
):
    with pytest.raises(ValidationError, match=message) as excinfo:
        run_ingest(
            source_uri=f"{scheme}://elastic:12?{option}=s3cret@localhost",
            source_table="bucket.scope.collection",
            dest_uri=f"duckdb:///{tmp_path / 'out.duckdb'}",
            dest_table="main.people",
        )

    assert clients == []
    assert "s3cret" not in str(excinfo.value)


def test_a_destination_password_cut_by_a_question_mark_is_not_shown(clients):
    with pytest.raises(ValidationError, match="destination URI's 'secure'") as excinfo:
        run_ingest(
            source_uri="csv:///does/not/exist.csv",
            source_table="people",
            # Not a number, so reading it as the port first would show it.
            dest_uri="elasticsearch://elastic:pa55?secure=s3cret@localhost:9200",
            dest_table="people",
        )

    assert clients == []
    assert "s3cret" not in str(excinfo.value)
    assert "pa55" not in str(excinfo.value)
