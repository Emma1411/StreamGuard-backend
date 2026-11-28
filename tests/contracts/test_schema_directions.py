import uuid
from decimal import Decimal

import pytest
from confluent_kafka.serialization import MessageField, SerializationContext

from core.repositories.schema_registry import build_deserializer, build_serializer, get_client
from core.utils.time import utc_now

pytestmark = pytest.mark.integration


@pytest.fixture
def topic():
    name = f"ci-dir-{uuid.uuid4().hex[:8]}"
    yield name
    client = get_client()
    try:
        client.delete_subject(f"{name}-value")
        client.delete_subject(f"{name}-value", permanent=True)
    except Exception:  # noqa: BLE001
        pass


def make_tx(**extra) -> dict:
    now = utc_now()
    return {
        "transaction_id": str(uuid.uuid4()), "account_id": "a1", "amount": Decimal("25.00"),
        "merchant_id": "m1", "merchant_category": "grocery",
        "home_lat": 45.5, "home_lon": -73.5, "merchant_lat": 45.6, "merchant_lon": -73.6,
        "event_time": now, "produced_at": now, **extra,
    }


def test_new_consumer_reads_old_data(topic):
    """BACKWARD : consumer v2 déployé avant le producer v2."""
    ctx = SerializationContext(topic, MessageField.VALUE)
    original = make_tx()
    payload = build_serializer("transaction")(original, ctx)

    decoded = build_deserializer("transaction.v2")(payload, ctx)

    assert decoded["device_id"] is None
    assert decoded["transaction_id"] == original["transaction_id"]


def test_old_consumer_ignores_new_field(topic):
    """Sens inverse : validator v1 encore en place quand le producer v2 démarre."""
    ctx = SerializationContext(topic, MessageField.VALUE)
    original = make_tx(device_id="dev-7")
    payload = build_serializer("transaction.v2")(original, ctx)

    decoded = build_deserializer("transaction")(payload, ctx)

    assert "device_id" not in decoded
    assert decoded["transaction_id"] == original["transaction_id"]