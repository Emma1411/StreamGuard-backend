from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from core.config.settings import get_settings
from core.config.topics import build_topic_specs


def ensure_topics() -> None:
    settings = get_settings()
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})

    specs = build_topic_specs(settings)
    new_topics = [
        NewTopic(
            s.name,
            num_partitions=s.partitions,
            replication_factor=s.replication_factor,
            config=s.config,
        )
        for s in specs
    ]

    futures = admin.create_topics(new_topics)
    for name, future in futures.items():
        try:
            future.result()
            print(f"[créé]  {name}")
        except KafkaException as exc:
            if exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                print(f"[existe] {name}")
            else:
                raise


if __name__ == "__main__":
    ensure_topics()