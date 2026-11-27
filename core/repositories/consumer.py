from typing import Any

from confluent_kafka import Consumer
from confluent_kafka.serialization import MessageField, SerializationContext

from core.config.settings import get_settings
from core.repositories.schema_registry import build_deserializer


def build_consumer(group_id: str, topics: list[str], offset_reset: str = "earliest",
                   read_committed: bool = True) -> Consumer:
    consumer = Consumer(
        {
            "bootstrap.servers": get_settings().kafka_bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": offset_reset,
            "enable.auto.commit": False,
            "isolation.level": "read_committed" if read_committed else "read_uncommitted",
        }
    )
    consumer.subscribe(topics)
    return consumer


class AvroDecoder:
    def __init__(self, schema_name: str):
        self._deserializer = build_deserializer(schema_name)

    def decode(self, msg) -> dict[str, Any]:
        return self._deserializer(
            msg.value(), SerializationContext(msg.topic(), MessageField.VALUE)
        )