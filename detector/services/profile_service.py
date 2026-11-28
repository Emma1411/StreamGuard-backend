from confluent_kafka.serialization import MessageField, SerializationContext

from core.config.topics import TOPIC_PROFILE
from core.repositories.schema_registry import build_serializer
from core.utils.time import from_ms, now_ms
from detector.models.account_state import AccountState


class ProfileService:
    def __init__(self, every_n: int, topic: str = TOPIC_PROFILE) -> None:
        self._every_n = every_n
        self._serializer = build_serializer("profile")
        self._ctx = SerializationContext(topic, MessageField.VALUE)

    def should_emit(self, acct: AccountState, new_alerts: int) -> bool:
        return new_alerts > 0 or acct.tx_count % self._every_n == 0

    def build(self, account_id: str, acct: AccountState) -> bytes:
        record = {
            "account_id": account_id,
            "n": acct.raw_stats.n,
            "mean": acct.raw_stats.mean,
            "std": acct.raw_stats.std,
            "last_event_time": from_ms(acct.watermark_ms) if acct.watermark_ms else None,
            "alerts_count": acct.alerts_count,
            "updated_at": from_ms(now_ms()),
        }
        return self._serializer(record, self._ctx)