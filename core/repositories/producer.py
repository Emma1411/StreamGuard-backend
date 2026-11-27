from typing import Any

from confluent_kafka import Producer
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

from core.config.settings import get_settings
from core.repositories.schema_registry import build_serializer
from core.utils.logging import get_logger

log = get_logger("producer")


def default_producer_config() -> dict[str, Any]:
    return {
        "bootstrap.servers": get_settings().kafka_bootstrap_servers,
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": "lz4",
        "linger.ms": 10,
        "batch.size": 65536,
    }


def _on_delivery(err, msg) -> None:
    if err is not None:
        log.error("échec livraison topic=%s : %s", msg.topic(), err)


class AvroProducer:
    """Producer idempotent qui sérialise la valeur en Avro via le Schema Registry."""

    def __init__(self, schema_name: str, overrides: dict[str, Any] | None = None):
        config = {**default_producer_config(), **(overrides or {})}
        self._producer = Producer(config)
        self._key_serializer = StringSerializer("utf-8")
        self._value_serializer = build_serializer(schema_name)

    def produce(
        self,
        topic: str,
        key: str,
        value: dict[str, Any],
        headers: list[tuple[str, bytes]] | None = None,
    ) -> None:
        payload = self._value_serializer(value, SerializationContext(topic, MessageField.VALUE))
        k = self._key_serializer(key)

        while True:
            try:
                self._producer.produce(
                    topic=topic,
                    key=k,
                    value=payload,
                    headers=headers,
                    on_delivery=_on_delivery,
                )
                break
            except BufferError:
                # file locale pleine : on laisse le client vider ses livraisons
                self._producer.poll(0.5)
        self._producer.poll(0)

    def flush(self, timeout: float = 30.0) -> int:
        return self._producer.flush(timeout)