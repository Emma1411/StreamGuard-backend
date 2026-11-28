from confluent_kafka.serialization import MessageField, SerializationContext

from core.config.topics import TOPIC_ALERTS
from core.repositories.schema_registry import build_serializer
from core.utils.hashing import make_alert_id
from core.utils.time import from_ms, now_ms
from detector.models.tx_view import TxView
from detector.rules.base import Detection


class AlertService:
    def __init__(self, topic: str = TOPIC_ALERTS) -> None:
        self._serializer = build_serializer("alert")
        self._ctx = SerializationContext(topic, MessageField.VALUE)

    def build(self, tx: TxView, detection: Detection) -> bytes:
        record = {
            "alert_id": make_alert_id(tx.transaction_id, detection.rule.value),
            "transaction_id": tx.transaction_id,
            "account_id": tx.account_id,
            "rule": detection.rule.value,
            "score": float(detection.score),
            "reason": detection.reason,
            "event_time": from_ms(tx.event_ms),
            "produced_at": from_ms(tx.produced_ms),
            "detected_at": from_ms(now_ms()),
        }
        return self._serializer(record, self._ctx)