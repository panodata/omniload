"""Kafka-specific decoding for the canonical mq-bridge Kafka source.

The canonical Kafka connector consumes through mq-bridge (``kafka+mqb://``). It
keeps the decoding vocabulary of the legacy native connector (``key_type``,
``value_type``, ``include``, ``select`` and the ``standard_v1``/``standard_v2``/
``flexible`` layouts), while its default remains the mq-bridge payload layout:
the decoded JSON payload becomes the row's columns alongside ``_mqb_id`` and
``_mqb_metadata``.
"""

from __future__ import annotations

import warnings
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

import meteorjson as orjson
from dlt.common.utils import digest128

from omniload.util.time import ensure_datetime_utc

# Payload layouts of the generic mq-bridge source.
PAYLOAD_FORMATS = frozenset({"json", "text"})
# Kafka event layouts inherited from the legacy native source.
KAFKA_FORMATS = frozenset({"standard_v1", "standard_v2", "flexible"})
ALL_FORMATS = PAYLOAD_FORMATS | KAFKA_FORMATS


@dataclass
class KafkaDecodingOptions:
    """Options controlling how a Kafka mq-bridge message becomes a dlt row."""

    key_type: Optional[str] = None
    value_type: Optional[str] = None
    format: str = "json"
    include: List[str] = field(default_factory=list)
    select: Optional[str] = None

    @classmethod
    def from_uri(cls, uri: str) -> "KafkaDecodingOptions":
        """Parse and validate the Kafka decoding options in a ``kafka+mqb://`` URI."""
        params = parse_qs(urlparse(uri).query)

        def _last(key: str) -> Optional[str]:
            values = params.get(key)
            return values[-1] if values else None

        key_type = _last("key_type")
        value_type = _last("value_type")
        for option, value in (("key_type", key_type), ("value_type", value_type)):
            if value is not None and value != "json":
                raise ValueError(
                    f"Unsupported Kafka {option} {value!r}; expected 'json'"
                )

        output_format = _last("format") or "json"
        include: List[str] = []
        include_raw = _last("include")
        if include_raw is not None:
            include = [item.strip() for item in include_raw.split(",") if item.strip()]
        select = _last("select")

        # As in the legacy native source, include/select choose the flexible layout.
        if include or select is not None:
            output_format = "flexible"

        if output_format not in ALL_FORMATS:
            supported = ", ".join(sorted(ALL_FORMATS))
            raise ValueError(
                f"Unsupported Kafka mq-bridge format {output_format!r}; "
                f"expected one of: {supported}"
            )

        return cls(
            key_type=key_type,
            value_type=value_type,
            format=output_format,
            include=include,
            select=select,
        )

    @property
    def needs_source_metadata(self) -> bool:
        """Whether the Kafka layout needs authoritative topic/partition/offset."""
        return self.format in KAFKA_FORMATS


class KafkaRecordProcessor:
    """Turn an ``mq_bridge.Message`` into a row in the selected Kafka layout."""

    def __init__(
        self, options: Optional[KafkaDecodingOptions] = None, topic: str = ""
    ) -> None:
        self.options = options or KafkaDecodingOptions()
        self.topic = topic

    def process(self, message: Any) -> Dict[str, Any]:
        """Build the output row for one mq-bridge message."""
        metadata = dict(getattr(message, "metadata", {}) or {})
        message_id = message.id

        # Default mq-bridge layouts keep the existing broker-agnostic row shape.
        if self.options.format in PAYLOAD_FORMATS:
            return self._payload_record(message, metadata, message_id)

        # Kafka event layouts use the standard `_kafka` payload and the legacy
        # `standard_v1`/`standard_v2`/`flexible` projection rules.
        standard_payload = self._standard_payload(message, metadata, message_id)
        if self.options.format == "standard_v1":
            warnings.warn(
                "Future versions of omniload will use the `standard_v2` output format. "
                "To retain compatibility, make sure to start using `format=standard_v1` early.",
                UserWarning,
                stacklevel=2,
            )
            return self._with_context(
                {
                    "_kafka": standard_payload,
                    "_kafka_msg_id": self._message_id(message, metadata),
                },
                metadata,
                message_id,
            )
        if self.options.format == "standard_v2":
            payload = dict(standard_payload)
            payload["msg_id"] = self._message_id(message, metadata)
            return self._with_context({"_kafka": payload}, metadata, message_id)

        # Flexible layout: project/select fields from the standard payload.
        if self.options.include:
            include_keys = {
                "data" if key == "value" else key for key in self.options.include
            }
            record = {
                key: value
                for key, value in standard_payload.items()
                if key in include_keys
            }
        elif self.options.select is not None:
            key = "data" if self.options.select == "value" else self.options.select
            selected = standard_payload.get(key)
            if isinstance(selected, dict):
                record = dict(selected)
            else:
                record = {"value": selected}
        else:
            record = standard_payload

        return self._with_context(record, metadata, message_id)

    def _payload_record(
        self, message: Any, metadata: Dict[str, Any], message_id: Any
    ) -> Dict[str, Any]:
        """Build the existing mq-bridge payload row (``json`` or ``text``)."""
        if self.options.format == "text":
            payload: Any = {"value": message.text()}
        else:
            payload = message.json()
            if not isinstance(payload, dict):
                payload = {"value": payload}
        return {"_mqb_id": message_id, "_mqb_metadata": metadata, **payload}

    def _standard_payload(
        self, message: Any, metadata: Dict[str, Any], message_id: Any
    ) -> Dict[str, Any]:
        """Build the legacy Kafka ``standard_payload`` from an mq-bridge message."""
        topic = metadata.get("mqb.src.kafka_topic") or self.topic or None
        partition, offset = self._position(metadata, message_id)

        key = metadata.get("mqb.src.kafka_key")
        if self.options.key_type == "json" and key is not None:
            key = orjson.loads(key.encode() if isinstance(key, str) else key)

        data: Any
        if self.options.value_type == "json":
            data = message.json()
        else:
            data = message.text()

        ts = self._timestamp(metadata)
        return {
            "partition": partition,
            "topic": topic,
            "key": key,
            "offset": offset,
            "ts": ts,
            "data": data,
        }

    @staticmethod
    def _position(
        metadata: Dict[str, Any], message_id: Any
    ) -> Tuple[Optional[int], Optional[int]]:
        """Recover partition/offset from source metadata or the fallback message id."""
        partition = _to_int(metadata.get("mqb.src.kafka_partition"))
        offset = _to_int(metadata.get("mqb.src.kafka_offset"))
        if partition is not None and offset is not None:
            return partition, offset

        # mq-bridge's single-topic fallback id packs partition in the high 64 bits
        # and offset in the low 64 bits; multi-topic ids are hashes, so metadata wins.
        numeric_id = _to_int(message_id)
        if numeric_id is not None:
            if partition is None:
                partition = (numeric_id >> 64) & 0xFFFFFFFF
            if offset is None:
                offset = numeric_id & ((1 << 64) - 1)
        return partition, offset

    @staticmethod
    def _timestamp(metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Build the legacy ``ts`` block, or mark it unavailable when mq-bridge omits it."""
        raw = metadata.get("mqb.src.kafka_timestamp")
        if raw is None:
            return {"type": 0, "value": None}
        ts_ms = _to_int(raw)
        return {
            "type": 1,
            "value": ensure_datetime_utc(ts_ms / 1e3) if ts_ms is not None else None,
        }

    @staticmethod
    def _message_id(message: Any, metadata: Dict[str, Any]) -> Any:
        """Return a stable message id for the legacy Kafka id columns."""
        if message.id is not None:
            return message.id
        topic = metadata.get("mqb.src.kafka_topic", "")
        partition = metadata.get("mqb.src.kafka_partition", "")
        key = metadata.get("mqb.src.kafka_key", "")
        return digest128(str(topic) + str(partition) + str(key))

    @staticmethod
    def _with_context(
        record: Dict[str, Any], metadata: Dict[str, Any], message_id: Any
    ) -> Dict[str, Any]:
        """Attach the mq-bridge merge key and raw metadata to every emitted row."""
        return {**record, "_mqb_id": message_id, "_mqb_metadata": metadata}


def _to_int(value: Any) -> Optional[int]:
    """Parse an integer that may arrive as an int, decimal string or 0x hex string."""
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        text = value.strip()
        try:
            return int(text, 0)
        except ValueError:
            try:
                return int(text)
            except ValueError:
                return None
    return None
