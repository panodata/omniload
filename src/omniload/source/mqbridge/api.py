import logging
from typing import Any, Optional
from urllib.parse import parse_qs, urlparse

logger = logging.getLogger(__name__)


class MqBridgeSource:
    """Consume from a broker via ``mq_bridge.Consumer`` and load through dlt.

    Delivery is at-least-once: each fully-yielded batch's token is acked in ``post_load``,
    after the load commits. A failed load — or a ``--yield-limit`` that truncates a batch
    mid-stream — leaves that batch un-acked, so it is redelivered and the resource merges on
    ``_mqb_id`` to dedup.
    """

    def __init__(self) -> None:
        self._consumer: Optional[Any] = None
        # Tokens of batches fully handed to the load package, to ack in post_load.
        self._pending_batches: list[Any] = []

    def handles_incrementality(self) -> bool:
        return True

    def dlt_source(self, uri: str, table: str, **kwargs):
        # mq-bridge owns both keys, so reject conflicting flags loudly instead of letting them
        # silently subvert the delivery guarantee. It manages offsets itself (incrementality),
        # and the resource merges on ``_mqb_id`` for effectively-once delivery. We read the user's
        # *original* request via the ``requested_*`` kwargs because run_ingest nulls
        # ``incremental_key`` for ``handles_incrementality`` sources before this runs.
        if kwargs.get("requested_incremental_key"):
            raise ValueError(
                "mq-bridge takes care of incrementality on its own, "
                "you should not provide --incremental-key"
            )
        if kwargs.get("requested_primary_key"):
            raise ValueError(
                "mq-bridge dedups on its own message id (_mqb_id); do not pass --primary-key, "
                "which would override the merge key and break exactly-once delivery"
            )

        from omniload.source.mqbridge.adapter import (
            endpoint_from_uri,
            ensure_plugin,
            mqbridge_resource,
        )

        transport, config = endpoint_from_uri(uri, table)

        params = parse_qs(urlparse(uri).query)

        def _param(key: str, default: Any, cast):
            return cast(params[key][-1]) if params.get(key) else default

        max_messages = _param("max_messages", 100_000, int)
        idle_timeout_ms = _param("idle_timeout_ms", 2_000, int)
        batch_size = _param("batch_size", 500, int)
        record_processor = None
        if transport == "kafka":
            # Canonical Kafka consumes through mq-bridge but keeps the legacy decoding
            # options and output layouts for jobs migrating from the native source.
            from omniload.source.mqbridge.kafka import (
                KafkaDecodingOptions,
                KafkaRecordProcessor,
            )

            options = KafkaDecodingOptions.from_uri(uri)
            fmt = options.format
            record_processor = KafkaRecordProcessor(options, topic=table).process
        else:
            fmt = _param("format", "json", str)
            if fmt not in ("json", "text"):
                raise ValueError(
                    f"Unsupported mq-bridge format {fmt!r}; expected 'json' or 'text'"
                )

        # Imported lazily (and after the cheap input validation above) so a bad URI or flag fails
        # fast without requiring the native mq-bridge wheel to be importable.
        from mq_bridge import Consumer

        self._consumer = None
        self._pending_batches = []

        # Open the Consumer lazily, on the resource's first pull (i.e. inside pipeline.run), not
        # here. run_ingest only guards the load region; opening eagerly would leak the broker
        # connection if a transform between here and the load raised. release/post_load see the
        # consumer via ``self._consumer``, which stays None until this runs.
        def open_consumer():
            # Plugin endpoints (Pulsar) must register themselves with mq-bridge before it can
            # build the consumer; built-in transports make this a no-op.
            ensure_plugin(transport)
            self._consumer = Consumer.from_config(config)
            return self._consumer

        name = table.split(".")[-1] if table else transport
        return mqbridge_resource(
            open_consumer,
            name=name,
            max_messages=max_messages,
            idle_timeout_ms=idle_timeout_ms,
            batch_size=batch_size,
            fmt=fmt,
            record_batch=self._pending_batches.append,
            record_processor=record_processor,
        )

    def post_load(self) -> None:
        # Ack exactly the batches that made it into the load package, then hand back whatever is
        # still outstanding — a batch truncated by --yield-limit — so it redelivers at once
        # rather than after a visibility timeout. ``ack`` drops its token from mq-bridge's
        # pending map, so the no-token nack can only reach batches we never acked.
        if self._consumer is not None:
            try:
                for token in self._pending_batches:
                    self._consumer.ack(token)
                self._nack_outstanding(self._consumer)
            finally:
                self._pending_batches = []
                self._consumer.close()
                self._consumer = None

    def release(self) -> None:
        # Nothing was acked, so nacking hands the whole run's messages back at once instead of
        # waiting for the un-acked batches to expire.
        if self._consumer is not None:
            try:
                self._nack_outstanding(self._consumer)
            finally:
                self._pending_batches = []
                self._consumer.close()
                self._consumer = None

    @staticmethod
    def _nack_outstanding(consumer: Any) -> None:
        """Hand every still-outstanding batch back to the broker, best effort.

        The no-token form covers batches that were polled but never recorded (one truncated
        mid-yield), which ``_pending_batches`` does not track. On a transport with no
        per-message nack — Kafka — this only leaves the offset unadvanced, so redelivery still
        waits for the next run or rebalance. A broker that already dropped the connection
        cannot be nacked at all, and closing is what frees the connection either way.
        """
        try:
            consumer.nack()
        except Exception as ex:
            logger.warning(
                "mq-bridge nack failed, falling back to redelivery on timeout: %s", ex
            )
