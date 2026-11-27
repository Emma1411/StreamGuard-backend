import time
import uuid
from datetime import timedelta
from decimal import Decimal

from confluent_kafka.admin import AdminClient, NewTopic

from core.config.settings import get_settings
from core.models.transaction import Transaction
from core.repositories.consumer import AvroDecoder, build_consumer
from core.repositories.producer import AvroProducer
from core.repositories.schema_registry import get_client, register_all
from core.utils.hashing import hash_account_id
from core.utils.time import utc_now


def main() -> None:
    settings = get_settings()
    topic = f"sg.smoke.{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})

    register_all()

    for f in admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)]).values():
        f.result()
    print(f"topic temporaire : {topic}")

    now = utc_now()
    account = hash_account_id("compte-test-001")
    tx = Transaction(
        transaction_id=str(uuid.uuid4()),
        account_id=account,
        amount=Decimal("42.50"),
        merchant_id="m-001",
        merchant_category="grocery",
        home_lat=45.5017, home_lon=-73.5673,
        merchant_lat=45.5088, merchant_lon=-73.5540,
        event_time=now - timedelta(seconds=1),
        produced_at=now,
    )

    producer = AvroProducer("transaction")
    producer.produce(topic, key=tx.account_id, value=tx.model_dump())
    assert producer.flush() == 0, "messages non livrés"
    print("produit OK (Avro + Registry)")

    consumer = build_consumer(f"smoke-{uuid.uuid4().hex[:6]}", [topic])
    decoder = AvroDecoder("transaction")

    received = None
    deadline = time.time() + 20
    while time.time() < deadline and received is None:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(msg.error())
        received = decoder.decode(msg)
    consumer.close()

    assert received is not None, "aucun message reçu"
    assert received["transaction_id"] == tx.transaction_id
    assert received["amount"] == Decimal("42.50")
    print("relu OK :", received["transaction_id"], received["amount"], received["event_time"])

    admin.delete_topics([topic])
    get_client().delete_subject(f"{topic}-value")
    print("nettoyage OK -> smoke test réussi")


if __name__ == "__main__":
    main()