import json
import logging
import os
import uuid
from datetime import datetime
from typing import Callable

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from governa.models import ColumnMeta, SchemaEvent, TrustLevel

logger = logging.getLogger(__name__)

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
SCHEMA_TOPIC = os.getenv("GOVERNA_SCHEMA_TOPIC", "schema_events")
CONSUMER_GROUP = os.getenv("GOVERNA_CONSUMER_GROUP", "governa-watcher")


def _parse_event(raw: dict) -> SchemaEvent:
    columns = [
        ColumnMeta(
            name=col["name"],
            dtype=col["dtype"],
            nullable=col.get("nullable", True),
            description=col.get("description", ""),
            sample_values=col.get("sample_values", []),
            pii_detected=col.get("pii_detected", False),
            pii_type=col.get("pii_type"),
            trust_level=TrustLevel(col.get("trust_level", TrustLevel.REVIEW_NEEDED.value)),
        )
        for col in raw.get("columns", [])
    ]
    return SchemaEvent(
        event_id=raw.get("event_id", str(uuid.uuid4())),
        event_type=raw.get("event_type", "table_updated"),
        table_name=raw["table_name"],
        database=raw.get("database", "default"),
        schema=raw.get("schema", "public"),
        columns=columns,
        source_system=raw.get("source_system", ""),
        occurred_at=datetime.fromisoformat(raw["occurred_at"])
        if "occurred_at" in raw
        else datetime.now(),
        raw_payload=raw,
    )


class SchemaWatcher:
    """
    Kafka consumer for the schema_events topic.
    Calls handler(event) for each message; handler receives a SchemaEvent.
    """

    def __init__(
        self,
        handler: Callable[[SchemaEvent], None],
        brokers: str = KAFKA_BROKERS,
        topic: str = SCHEMA_TOPIC,
        group_id: str = CONSUMER_GROUP,
    ):
        self.handler = handler
        self.brokers = brokers
        self.topic = topic
        self.group_id = group_id
        self._consumer: KafkaConsumer | None = None

    def _build_consumer(self) -> KafkaConsumer:
        return KafkaConsumer(
            self.topic,
            bootstrap_servers=self.brokers,
            group_id=self.group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        )

    def run(self) -> None:
        logger.info("SchemaWatcher connecting to %s, topic=%s", self.brokers, self.topic)
        try:
            self._consumer = self._build_consumer()
        except NoBrokersAvailable as exc:
            logger.error("Kafka unavailable: %s", exc)
            raise

        for message in self._consumer:
            try:
                event = _parse_event(message.value)
                logger.info("Received event %s for table %s", event.event_type, event.table_name)
                self.handler(event)
            except Exception:
                logger.exception("Failed to process message offset=%s", message.offset)

    def close(self) -> None:
        if self._consumer:
            self._consumer.close()
