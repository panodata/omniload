"""An unknown value of a URI's TLS option must not connect without TLS."""

import pymongo
import pytest

import omniload.source.couchbase.adapter as couchbase_adapter
import omniload.source.elasticsearch.adapter as source_adapter
import omniload.source.mongodb.helpers as mongodb_helpers
import omniload.target.elasticsearch.adapter as target_adapter
from omniload import ValidationError, run_ingest
from omniload.source.couchbase.api import CouchbaseSource
from omniload.source.elasticsearch.api import ElasticsearchSource
from omniload.source.mongodb.adapter import mongodb, mongodb_insert
from omniload.source.mongodb.api import MongoDbSource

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
    monkeypatch.setattr(mongodb_helpers, "MongoClient", connect)
    # The MongoDB sink imports the client when it loads.
    monkeypatch.setattr(pymongo, "MongoClient", connect)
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


def _mongodb_source(uri):
    MongoDbSource().dlt_source(uri, "db.people")


def _mongodb_whole_database(uri):
    list(mongodb(uri, database="db").resources)


def _mongodb_destination(uri):
    sink = mongodb_insert(uri)().config_params["destination_callable"]
    sink([], {"name": "people"})


@pytest.mark.parametrize(
    "connect", [_mongodb_source, _mongodb_whole_database, _mongodb_destination]
)
@pytest.mark.parametrize(
    ("value", "expected"),
    [
        *((value, "true") for value in TRUE_VALUES),
        *((value, "false") for value in FALSE_VALUES),
    ],
)
def test_mongodb_tls_reaches_the_client_as_it_reads_it(
    clients, connect, value, expected
):
    uri = "mongodb://elastic:s3%3Fcret@localhost/?w=1&tls={}&appName=a"
    with pytest.raises(Connected):
        connect(uri.format(value))

    [((given,), _)] = clients
    assert given == uri.format(expected)


@pytest.mark.parametrize("value", REFUSED_VALUES)
@pytest.mark.parametrize(
    ("uri", "option"),
    [
        ("elasticsearch://elastic:s3cret@localhost:9200", "secure"),
        ("elasticsearch://elastic:s3cret@localhost:9200", "verify_certs"),
        ("couchbase://elastic:s3cret@localhost", "ssl"),
        ("mongodb://elastic:s3cret@localhost/", "tls"),
        ("mongodb://elastic:s3cret@localhost/", "ssl"),
        ("mongodb+srv://elastic:s3cret@localhost/", "tls"),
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
@pytest.mark.parametrize(
    ("uri", "option"),
    [
        ("elasticsearch://elastic:s3cret@localhost:9200", "secure"),
        ("mongodb://elastic:s3cret@localhost/", "tls"),
        ("mongodb+srv://elastic:s3cret@localhost/", "ssl"),
    ],
)
def test_the_destination_refuses_any_other_value_before_the_source_is_read(
    clients, uri, option, value, dry_run
):
    # The file does not exist: reading the source first would report that instead.
    with pytest.raises(
        ValidationError, match=f"destination URI's '{option}'"
    ) as excinfo:
        run_ingest(
            source_uri="csv:///does/not/exist.csv",
            source_table="people",
            dest_uri=f"{uri}?{option}={value}",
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
