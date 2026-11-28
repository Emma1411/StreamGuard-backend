import sys
import uuid

from confluent_kafka import Producer
from confluent_kafka.serialization import MessageField, SerializationContext

from chaos.common import collect_by_key, write_report
from core.config.settings import get_settings
from core.config.topics import TOPIC_RAW
from core.repositories.producer import AvroProducer
from core.repositories.schema_registry import build_serializer
from core.utils.hashing import hash_account_id
from scripts.validator_check import make_tx

N = 1000


def main() -> None:
    account = hash_account_id(f"poison-{uuid.uuid4()}")
    key = account.encode()
    producer = AvroProducer("transaction")

    good_payload = build_serializer("transaction")(make_tx(account), SerializationContext(TOPIC_RAW, MessageField.VALUE))
    poisons = [b"\x00\x00\x00\x00\x99not-avro", good_payload[:-6], b"\xffjunk"]

    for _ in range(N):
        producer.produce(TOPIC_RAW, account, make_tx(account))
    producer.flush()

    raw = Producer({"bootstrap.servers": get_settings().kafka_bootstrap_servers})
    for bad in poisons:
        raw.produce(TOPIC_RAW, key=key, value=bad)
    raw.flush()

    for _ in range(N):  # messages valides APRÈS les messages empoisonnés, même partition
        producer.produce(TOPIC_RAW, account, make_tx(account))
    producer.flush()

    valid_ids, dlq = collect_by_key(key, want_valid=2 * N, want_dlq=len(poisons))
    payloads_ok = sorted(d["value"] for d in dlq) == sorted(poisons)
    reasons = {d["reason"] for d in dlq}

    result = {"valid": len(valid_ids), "valid_unique": len(set(valid_ids)), "dlq": len(dlq),
              "dlq_reasons": sorted(reasons), "dlq_payload_unchanged": payloads_ok}
    ok = (len(set(valid_ids)) == 2 * N and len(dlq) == len(poisons)
          and reasons == {"SCHEMA_ERROR"} and payloads_ok)
    result["passed"] = ok
    write_report("poison-message", result)
    print(result)
    print("RÉSULTAT :", "PASS (la partition n'est pas bloquée)" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()