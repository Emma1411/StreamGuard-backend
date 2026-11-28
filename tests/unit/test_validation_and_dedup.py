from datetime import datetime, timedelta, timezone
from decimal import Decimal

from core.models.enums import RejectReason
from validator.services.dedup_service import is_duplicate
from validator.services.validation_service import ValidationService


def make_service(decoder):
    service = ValidationService.__new__(ValidationService)  # évite le Schema Registry
    service._max_future_ms = 5 * 60 * 1000
    service._deserializer = decoder
    return service


def good(**overrides):
    tx = {"transaction_id": "t1", "account_id": "a1", "amount": Decimal("25.00"),
          "merchant_id": "m1", "merchant_category": "grocery",
          "home_lat": 45.5, "home_lon": -73.5, "merchant_lat": 45.6, "merchant_lon": -73.6,
          "event_time": datetime.now(timezone.utc), "produced_at": datetime.now(timezone.utc)}
    tx.update(overrides)
    return tx


def check(tx):
    return make_service(lambda raw, ctx: tx).validate(b"payload")


def test_valid_transaction():
    r = check(good())
    assert r.ok and r.transaction_id == "t1" and r.account_id == "a1"


def test_empty_payload_and_decoder_failure():
    assert make_service(lambda raw, ctx: good()).validate(b"").reason == RejectReason.SCHEMA_ERROR
    assert make_service(lambda raw, ctx: good()).validate(None).reason == RejectReason.SCHEMA_ERROR

    def boom(raw, ctx):
        raise ValueError("octets invalides")
    assert make_service(boom).validate(b"x").reason == RejectReason.SCHEMA_ERROR


def test_missing_fields():
    assert check(good(transaction_id="  ")).reason == RejectReason.MISSING_FIELD
    assert check(good(account_id=None)).reason == RejectReason.MISSING_FIELD
    assert check(good(amount=None)).reason == RejectReason.MISSING_FIELD


def test_invalid_values():
    for bad in ({"amount": Decimal("-5")}, {"amount": Decimal("0")}, {"amount": Decimal("NaN")},
                {"merchant_lat": 91.0}, {"home_lon": -181.0}):
        assert check(good(**bad)).reason == RejectReason.INVALID_VALUE, bad


def test_future_event_limit():
    now = datetime.now(timezone.utc)
    assert check(good(event_time=now + timedelta(minutes=4))).ok
    assert check(good(event_time=now + timedelta(minutes=6))).reason == RejectReason.FUTURE_EVENT


class FakeState:
    def __init__(self):
        self.data = {}

    def get(self, key, default=None):
        return self.data.get(key, default)

    def set(self, key, value):
        self.data[key] = value


def test_dedup_detects_duplicate_and_expires_after_ttl():
    state, ttl = FakeState(), 10 * 60 * 1000
    assert not is_duplicate(state, "t1", 0, ttl)
    assert is_duplicate(state, "t1", 1_000, ttl)
    assert not is_duplicate(state, "t2", 1_000, ttl)
    assert not is_duplicate(state, "t1", ttl + 5_000, ttl)  # t1 est sorti de la fenêtre


def test_dedup_state_stays_bounded():
    state, ttl = FakeState(), 60_000
    for i in range(1000):
        is_duplicate(state, f"t{i}", i * 1_000, ttl)
    assert len(state.get("seen")) <= 61