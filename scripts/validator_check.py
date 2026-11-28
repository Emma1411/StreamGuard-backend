import sys
import uuid
from collections import Counter
from datetime import timedelta
from decimal import Decimal

from confluent_kafka import Producer

from chaos.common import collect_by_key
from core.config.settings import get_settings
from core.config.topics import TOPIC_RAW
from core.models.transaction import Transaction
from core.repositories.producer import AvroProducer
from core.utils.hashing import hash_account_id
from core.utils.time import utc_now

POISON = b"\x00\x00\x00\x00\x99not-avro"

EXPECTED_VALID = 2
EXPECTED_DLQ = {"SCHEMA_ERROR": 1, "INVALID_VALUE": 2, "FUTURE_EVENT": 1, "DUPLICATE": 1}


def make_tx(account: str, **overrides) -> dict:
    now = utc_now()
    base = dict(
        transaction_id=str(uuid.uuid4()), account_id=account, amount=Decimal("25.00"),
        merchant_id="m-001", merchant_category="grocery",
        home_lat=45.5, home_lon=-73.56, merchant_lat=45.51, merchant_lon=-73.55,
        event_time=now, produced_at=now,
    )
    base.update(overrides)
    return Transaction(**base).model_dump()


def main() -> None:
    account = hash_account_id(f"check-{uuid.uuid4().hex[:6]}")
    key = account.encode()

    now = utc_now()
    dup = make_tx(account)
    cases = [
        make_tx(account),                                       # valide
        make_tx(account, amount=Decimal("-5.00")),              # INVALID_VALUE
        make_tx(account, merchant_lat=95.0),                    # INVALID_VALUE
        make_tx(account, event_time=now + timedelta(hours=1)),  # FUTURE_EVENT
        dup,                                                    # valide (1re fois)
        dup,                                                    # DUPLICATE
    ]
    producer = AvroProducer("transaction")
    for tx in cases:
        producer.produce(TOPIC_RAW, account, tx)
    producer.flush()

    raw = Producer({"bootstrap.servers": get_settings().kafka_bootstrap_servers})
    raw.produce(TOPIC_RAW, key=key, value=POISON)               # SCHEMA_ERROR
    raw.flush()
    print(f"envoyé : 7 messages pour le compte {account[:12]}...")

    valid_ids, dlq = collect_by_key(key, want_valid=EXPECTED_VALID, want_dlq=sum(EXPECTED_DLQ.values()),
                                    timeout_s=90)
    reasons = Counter(d["reason"] for d in dlq)
    poison = next((d for d in dlq if d["reason"] == "SCHEMA_ERROR"), None)
    poison_ok = poison is not None and poison["value"] == POISON

    print(f"valid : {len(valid_ids)} (attendu {EXPECTED_VALID})")
    print(f"DLQ   : {dict(reasons)} (attendu {EXPECTED_DLQ})")
    if poison:
        print("en-têtes du message empoisonné :", {k: v.decode() for k, v in poison["headers"].items()})
    print(f"payload empoisonné inchangé : {poison_ok}")

    ok = len(valid_ids) == EXPECTED_VALID and dict(reasons) == EXPECTED_DLQ and poison_ok
    print("RÉSULTAT :", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()