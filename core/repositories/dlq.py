from confluent_kafka import Message, Producer

from core.config.settings import get_settings
from core.config.topics import TOPIC_DLQ
from core.models.enums import RejectReason
from core.utils.time import now_ms


class DlqWriter:
    """Écrit en DLQ le payload ORIGINAL (octets inchangés) + en-têtes de diagnostic."""

    def __init__(self) -> None:
        self._producer = Producer(
            {
                "bootstrap.servers": get_settings().kafka_bootstrap_servers,
                "enable.idempotence": True,
                "acks": "all",
            }
        )

    def send(self, msg: Message, reason: RejectReason, detail: str = "") -> None:
        headers = [
            ("reason", reason.value.encode()),
            ("detail", detail.encode()[:500]),
            ("source_topic", msg.topic().encode()),
            ("source_partition", str(msg.partition()).encode()),
            ("source_offset", str(msg.offset()).encode()),
            ("rejected_at", str(now_ms()).encode()),
        ]
        self._producer.produce(
            topic=TOPIC_DLQ,
            key=msg.key(),
            value=msg.value(),
            headers=headers,
        )
        self._producer.poll(0)

    def flush(self, timeout: float = 30.0) -> int:
        return self._producer.flush(timeout)