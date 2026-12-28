from importlib import import_module
from typing import Any, Callable, Dict, Iterable, NamedTuple, Optional, Tuple
from urllib.parse import ParseResult, parse_qs, urlparse

import dlt
from dlt.common.typing import TDataItem

from omniload.util.uri import boolean_option

# mq-bridge takes an endpoint config {<transport>: {...}}; see mq_bridge.config. We address it
# via compound <transport>+mqb schemes, e.g. kafka+mqb://localhost:9092?group_id=g or
# memory+mqb://?topic=orders. --source-table supplies the topic/subject/queue.

# Query params for the resource loop, not the endpoint config.
RESOURCE_PARAMS = frozenset(
    {
        "max_messages",
        "idle_timeout_ms",
        "batch_size",
        "format",
    }
)

# Endpoint fields that parse_qs returns as strings but mq-bridge expects typed.
_INT_FIELDS = frozenset(
    {
        "capacity",
        "prefetch_count",
        "qos",
        "max_inflight",
        "keep_alive_seconds",
        "session_expiry_interval",
        "queue_capacity",
        "request_timeout_ms",
        "stream_max_bytes",
        "stream_max_messages",
        "wait_time_seconds",  # aws (SQS long-poll)
        "internal_buffer_size",  # zeromq, ibmmq, redis-streams
        "max_message_size",  # ibmmq
        "wait_timeout_ms",  # ibmmq (consumer poll timeout)
        "block_ms",  # redis-streams (XREADGROUP block)
        "redelivery_timeout_ms",  # redis-streams (PEL reclaim)
        "maxlen",  # redis-streams (stream trim)
        "reader_connections",  # redis-streams
        "routed_queue_capacity",  # websocket
        "backlog",  # websocket
    }
)
_BOOL_FIELDS = frozenset(
    {
        "delayed_ack",
        "no_jetstream",
        "request_reply",
        "subscribe_mode",
        "subscriber_mode",
        "clean_session",
        "no_declare_queue",
        "no_persistence",
        "enable_nack",
        "shared",
        "binary_payload_mode",  # aws
        "bind",  # zeromq
        "disable_status_inq",  # ibmmq
        "read_from_start",  # redis-streams
        "approx_trim",  # redis-streams
        "required",  # tls.required
        "accept_invalid_certs",  # tls.accept_invalid_certs
        "source_metadata",  # kafka (mq-bridge provenance metadata)
    }
)


class _Transport(NamedTuple):
    """How a transport turns a ``<transport>+mqb://`` URI into its mq-bridge config.

    ``table_field`` is the field ``--source-table`` fills (topic/subject/queue/queue_url).
    ``authority_field`` is the field the URI authority fills (usually ``url``), or ``None`` when
    the transport has no connection URL — SQS names the queue through ``table_field`` instead.
    ``render`` turns the parsed URI into the authority value, prefixing the broker scheme.

    For memory, ``authority_field`` and ``table_field`` are the same slot (``url``/``topic`` are
    aliases), which makes "either the authority or ``?topic=``, not both" fall out for free.

    ``config_key`` is the key mq-bridge itself uses, when it differs from the scheme. A URI scheme
    cannot contain an underscore (RFC 3986), so ``redis_streams`` is addressed as
    ``redis-streams+mqb://``. ``plugin`` names the Python module of a native endpoint plugin that
    must register the endpoint before mq-bridge can build it, and ``extra`` the omniload extra
    that installs it — the two need not match the scheme.
    """

    table_field: str
    authority_field: Optional[str] = None
    render: Optional[Callable[[ParseResult], str]] = None
    config_key: Optional[str] = None
    plugin: Optional[str] = None
    extra: Optional[str] = None


def _split_host_port(hostport: str) -> Tuple[str, str]:
    """Split an authority entry into its host and optional port.

    Brackets around an IPv6 literal are URI syntax, not part of the host, so
    they are removed before the host is handed to the transport.
    """
    if hostport.startswith("["):
        host, separator, remainder = hostport[1:].partition("]")
        if separator:
            port = remainder[1:] if remainder.startswith(":") else ""
            return host, port
    if hostport.count(":") == 1:
        host, _, port = hostport.partition(":")
        return host, port
    return hostport, ""


def _ibmmq_conn_name(parsed: ParseResult) -> str:
    """Render the authority as an IBM MQ connection name list (``host(port)``).

    IBM MQ addresses queue managers as ``host(port)`` rather than ``host:port``, and accepts a
    comma-separated list for failover. We accept the familiar ``host:port[,host:port]`` authority
    (consistent with kafka/nats), including bracketed IPv6 literals, and translate each entry; a
    bare host is passed through as-is.
    """
    names = []
    for hostport in parsed.netloc.split(","):
        hostport = hostport.strip()
        if not hostport:
            continue
        host, port = _split_host_port(hostport)
        names.append(f"{host}({port})" if port else host)
    return ",".join(names)


# kafka/nats take a comma-separated host list in the authority (cluster/replica); mqtt and amqp
# are single-host (front them with a load balancer / DNS for HA). zeromq also accepts ipc:// —
# pass ?url= to override the tcp:// default. ibmmq needs queue_manager + channel as query params
# and consumes from a queue (?topic= switches to pub/sub subscriber mode).
_TRANSPORTS: Dict[str, _Transport] = {
    "kafka": _Transport(
        "topic", "url", lambda p: p.netloc
    ),  # bare broker list, no scheme
    "nats": _Transport("subject", "url", lambda p: f"nats://{p.netloc}"),
    "amqp": _Transport("queue", "url", lambda p: f"amqp://{p.netloc}{p.path}"),
    "mqtt": _Transport("topic", "url", lambda p: f"tcp://{p.netloc}"),
    "zeromq": _Transport("topic", "url", lambda p: f"tcp://{p.netloc}"),
    "aws": _Transport(
        "queue_url"
    ),  # SQS: queue_url is itself the URL, no connection url
    "ibmmq": _Transport("queue", "url", _ibmmq_conn_name),
    "memory": _Transport("topic", "topic", lambda p: f"{p.netloc}{p.path}"),
    "redis-streams": _Transport(
        "stream", "url", lambda p: f"redis://{p.netloc}", config_key="redis_streams"
    ),
    "websocket": _Transport("path", "url", lambda p: p.netloc),
    "pulsar": _Transport(
        "topic",
        "url",
        lambda p: f"pulsar://{p.netloc}",
        plugin="mq_bridge_pulsar",
        extra="pulsar",
    ),
}


def ensure_plugin(transport: str) -> None:
    """Register the native endpoint plugin ``transport`` needs, if it needs one.

    Pulsar is not built into mq-bridge; it ships as a separate wheel that registers itself at
    runtime. Registering twice is a no-op, so calling this per consumer is safe.
    """
    spec = _TRANSPORTS.get(transport)
    if spec is None or spec.plugin is None:
        return
    try:
        module = import_module(spec.plugin)
    except ImportError as ex:
        # Chained, not suppressed: an installed plugin whose native library fails to load also
        # raises ImportError, and "not installed" would be a lie without the original cause.
        raise ValueError(
            f"The {transport!r} transport needs the {spec.plugin} plugin, which is not "
            f"installed (or failed to load: {ex}). Install it with "
            f"`pip install 'omniload[{spec.extra}]'`."
        ) from ex
    module.register()


def _coerce(key: str, value: str) -> Any:
    if key in _INT_FIELDS:
        try:
            return int(value)
        except ValueError:
            raise ValueError(
                f"Query parameter {key!r} expects an integer, got {value!r}"
            )
    if key in _BOOL_FIELDS:
        return value.strip().lower() in ("1", "true", "yes", "on")
    return value


def _assign(config: Dict[str, Any], key: str, value: str) -> None:
    """Set ``key`` on ``config``, expanding dotted keys into nested config blocks.

    ``tls.required=true`` becomes ``{"tls": {"required": True}}``, so nested mq-bridge blocks
    (TLS/mTLS settings) are expressible as flat query parameters. Coercion keys off the leaf
    segment, so ``tls.required`` is still treated as a boolean.
    """
    *parents, leaf = key.split(".")
    # librdkafka settings contain dots themselves; keep the remainder under
    # `consumer_options` as one key instead of splitting it into nested blocks.
    if parents and parents[0] == "consumer_options":
        parents, leaf = parents[:1], key.split(".", 1)[1]
    node = config
    for part in parents:
        child = node.setdefault(part, {})
        if not isinstance(child, dict):
            raise ValueError(
                f"Conflicting query parameter {key!r}: {part!r} is set both as a value "
                "and as a nested block"
            )
        node = child
    node[leaf] = _coerce(leaf, value)


def endpoint_from_uri(uri: str, table: str) -> Tuple[str, Dict[str, Dict[str, Any]]]:
    """Translate a ``<transport>+mqb://`` URI into ``(transport, Consumer.from_config arg)``.

    The returned transport is the scheme's name, which ``ensure_plugin`` keys off; the config is
    keyed by the name mq-bridge itself uses, which differs for ``redis-streams``.
    """
    parsed = urlparse(uri)
    scheme = parsed.scheme
    if not scheme.endswith("+mqb"):
        raise ValueError(f"Not an mq-bridge URI scheme: {scheme!r}")

    transport = scheme[: -len("+mqb")]
    spec = _TRANSPORTS.get(transport)
    if spec is None:
        supported = ", ".join(sorted(_TRANSPORTS))
        raise ValueError(
            f"Unsupported mq-bridge transport: {transport!r}. Supported: {supported}"
        )

    params = parse_qs(parsed.query)
    if transport == "kafka":
        legacy_layout = sorted(
            {"key_type", "value_type", "include", "select"} & params.keys()
        )
        legacy_connection = sorted(
            name
            for name in params
            if name in {"bootstrap_servers", "security_protocol", "batch_timeout"}
            or name.startswith("sasl_")
        )
        if legacy_layout or legacy_connection:
            legacy = legacy_layout + legacy_connection
            raise ValueError(
                "kafka+mqb:// does not support legacy Kafka options: "
                f"{', '.join(legacy)}. See the migration table in the Kafka "
                "connector documentation for kafka+mqb:// equivalents; use "
                "kafka:// for the event layouts and Kafka key or timestamp."
            )
    # `_coerce` reads an unknown boolean as false, and `parse_qs` drops an empty one. For
    # this option, either would connect without TLS.
    boolean_option(uri, "tls.required", default=False, side="source", on_off=True)

    config: Dict[str, Any] = {}
    for key, values in params.items():
        if key in RESOURCE_PARAMS or not values:
            continue
        _assign(config, key, values[-1])

    # The authority fills its field unless an explicit ?url= / ?topic= already did; --source-table
    # fills the topic-like field likewise. Explicit query params always win over both.
    if spec.authority_field and spec.render and spec.authority_field not in config:
        value = spec.render(parsed)
        if value:
            config[spec.authority_field] = value
    if table and spec.table_field not in config:
        config[spec.table_field] = table

    return transport, {spec.config_key or transport: config}


def mqbridge_resource(
    open_consumer: Callable[[], Any],
    *,
    name: str,
    max_messages: int,
    idle_timeout_ms: int,
    batch_size: int,
    fmt: str,
    record_batch: Callable[[Any], None],
):
    """Bounded merge-mode resource draining a consumer for one pipeline run.

    ``open_consumer`` is invoked once on the resource's first pull to open the broker
    connection, so nothing is opened until extraction actually starts. Records carry
    ``_mqb_id`` (the merge key) and ``_mqb_metadata``. Nothing is acked here; each
    fully-yielded batch's token is handed to ``record_batch`` so ``MqBridgeSource.post_load``
    can ack exactly those batches after the load commits.
    """

    def reader() -> Iterable[TDataItem]:
        consumer = open_consumer()
        drained = 0
        while drained < max_messages:
            messages, token = consumer.poll_batch(
                max=min(batch_size, max_messages - drained),
                timeout_ms=idle_timeout_ms,
            )
            if not messages:
                break  # idle or end-of-stream
            for message in messages:
                if fmt == "text":
                    payload: Any = {"value": message.text()}
                else:
                    raw_payload = getattr(message, "payload", None)
                    if raw_payload is not None and len(raw_payload) == 0:
                        # Tombstone messages have an empty payload; keep them as a null value
                        # so a compacted topic cannot stall consumption.
                        payload = {"value": None}
                    else:
                        try:
                            payload = message.json()
                        except ValueError:
                            # A non-JSON payload is kept as text instead of blocking the
                            # partition at the same message on every run.
                            payload = {"value": message.text()}
                        if not isinstance(payload, dict):
                            payload = {"value": payload}
                yield {
                    "_mqb_id": message.id,
                    "_mqb_metadata": dict(message.metadata),
                    **payload,
                }
            # Every message in this batch has now been yielded (so it is in the load
            # package); record its token for post_load to ack. If a --yield-limit
            # (dlt add_limit) truncates the stream mid-batch, control never reaches here
            # for that batch, so its token stays outstanding and the batch is redelivered
            # next run and deduped on _mqb_id — we never ack messages we didn't load.
            record_batch(token)
            drained += len(messages)

    return dlt.resource(
        reader,
        name=name,
        write_disposition="merge",
        primary_key="_mqb_id",
    )()
