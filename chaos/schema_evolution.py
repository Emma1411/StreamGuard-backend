import sys
import uuid

from confluent_kafka.schema_registry import Schema

from chaos.common import collect_by_key, write_report
from core.config.topics import TOPIC_RAW
from core.repositories.producer import AvroProducer
from core.repositories.schema_registry import get_client, load_schema, register_all
from core.utils.hashing import hash_account_id
from scripts.validator_check import make_tx

N = 1000
SUBJECT = f"{TOPIC_RAW}-value"


def main() -> None:
    register_all()  # v1 + compatibilité BACKWARD
    client = get_client()

    v2 = Schema(load_schema("transaction.v2"), "AVRO")
    breaking = Schema(
        load_schema("transaction").replace(
            '"fields": [', '"fields": [{"name": "required_extra", "type": "string"},', 1),
        "AVRO",
    )
    v2_compatible = client.test_compatibility(SUBJECT, v2)
    breaking_compatible = client.test_compatibility(SUBJECT, breaking)
    print(f"v2 (device_id nullable, défaut null) compatible : {v2_compatible}")
    print(f"schéma cassant (champ requis sans défaut) compatible : {breaking_compatible}")

    account = hash_account_id(f"schema-{uuid.uuid4()}")
    producer = AvroProducer("transaction.v2")  # nouveau producer : enregistre v2 au premier envoi
    for i in range(N):
        tx = make_tx(account)
        tx["device_id"] = f"dev-{i % 7}" if i % 2 else None
        producer.produce(TOPIC_RAW, account, tx)
    producer.flush()

    valid_ids, dlq = collect_by_key(account.encode(), want_valid=N, want_dlq=0, timeout_s=90)
    versions = client.get_versions(SUBJECT)

    result = {"v2_compatible": v2_compatible, "breaking_rejected": not breaking_compatible,
              "sent_v2": N, "valid": len(set(valid_ids)), "dlq": len(dlq), "subject_versions": versions}
    ok = v2_compatible and not breaking_compatible and len(set(valid_ids)) == N and not dlq
    result["passed"] = ok
    write_report("schema-evolution", result)
    print(result)
    print("RÉSULTAT :", "PASS (validator v1 lit les messages v2 sans arrêt)" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()