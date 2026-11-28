from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from confluent_kafka.serialization import MessageField, SerializationContext

from core.config.topics import TOPIC_RAW
from core.models.enums import RejectReason
from core.repositories.schema_registry import build_deserializer
from core.utils.time import now_ms, to_ms

REQUIRED_STRINGS = ("transaction_id", "account_id", "merchant_id", "merchant_category")


@dataclass
class ValidationResult:
    ok: bool
    reason: RejectReason | None = None
    detail: str = ""
    transaction_id: str | None = None
    account_id: str | None = None
    event_ms: int | None = None


def _reject(reason: RejectReason, detail: str) -> ValidationResult:
    return ValidationResult(ok=False, reason=reason, detail=detail)


class ValidationService:
    """Contrôles 1 à 3 (le contrôle 4, doublon, est dans dedup_service)."""

    def __init__(self, max_future_minutes: float):
        self._deserializer = build_deserializer("transaction")
        self._max_future_ms = int(max_future_minutes * 60 * 1000)

    def validate(self, raw: bytes | None) -> ValidationResult:
        # 1. désérialisation Avro
        if not raw:
            return _reject(RejectReason.SCHEMA_ERROR, "payload vide")
        try:
            tx = self._deserializer(raw, SerializationContext(TOPIC_RAW, MessageField.VALUE))
        except Exception as exc:  # noqa: BLE001 - tout échec de décodage est un rejet
            return _reject(RejectReason.SCHEMA_ERROR, f"{type(exc).__name__}: {exc}")
        if not isinstance(tx, dict):
            return _reject(RejectReason.SCHEMA_ERROR, "valeur Avro non décodable")

        # 2. champs obligatoires et types
        for name in REQUIRED_STRINGS:
            value = tx.get(name)
            if not isinstance(value, str) or not value.strip():
                return _reject(RejectReason.MISSING_FIELD, f"{name} absent ou vide")

        amount = tx.get("amount")
        event_time = tx.get("event_time")
        if not isinstance(amount, Decimal):
            return _reject(RejectReason.MISSING_FIELD, "amount absent ou de mauvais type")
        if not isinstance(event_time, datetime):
            return _reject(RejectReason.MISSING_FIELD, "event_time absent ou de mauvais type")

        # 3. règles métier
        if not amount.is_finite() or amount <= 0:
            return _reject(RejectReason.INVALID_VALUE, f"amount={amount}")

        for name in ("home_lat", "merchant_lat"):
            if not -90.0 <= tx[name] <= 90.0:
                return _reject(RejectReason.INVALID_VALUE, f"{name}={tx[name]}")
        for name in ("home_lon", "merchant_lon"):
            if not -180.0 <= tx[name] <= 180.0:
                return _reject(RejectReason.INVALID_VALUE, f"{name}={tx[name]}")

        event_ms = to_ms(event_time)
        if event_ms > now_ms() + self._max_future_ms:
            return _reject(RejectReason.FUTURE_EVENT, f"event_time={event_time.isoformat()}")

        return ValidationResult(
            ok=True,
            transaction_id=tx["transaction_id"],
            account_id=tx["account_id"],
            event_ms=event_ms,
        )