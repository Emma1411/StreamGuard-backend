from confluent_kafka import Consumer, TopicPartition

from core.config.settings import get_settings


class LagReader:
    """Lecture bloquante (appelée via asyncio.to_thread) des offsets committés d'un groupe."""

    def __init__(self) -> None:
        self._consumers: dict[str, Consumer] = {}

    def _consumer(self, group: str) -> Consumer:
        consumer = self._consumers.get(group)
        if consumer is None:
            consumer = Consumer(
                {
                    "bootstrap.servers": get_settings().kafka_bootstrap_servers,
                    "group.id": group,
                    "enable.auto.commit": False,
                }
            )
            self._consumers[group] = consumer
        return consumer

    def sample(self, group: str, topic: str) -> dict:
        consumer = self._consumer(group)
        partitions = list(consumer.list_topics(topic, timeout=5).topics[topic].partitions)
        tps = [TopicPartition(topic, p) for p in partitions]
        committed = {tp.partition: tp.offset for tp in consumer.committed(tps, timeout=5)}

        lag = 0
        total = 0
        for p in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=5)
            offset = committed[p] if committed[p] >= 0 else low
            lag += max(high - offset, 0)
            total += offset
        return {"lag": lag, "committed_total": total}

    def topic_size(self, topic: str) -> int:
        """Somme (high - low) des partitions ; approximatif (marqueurs de transaction inclus)."""
        consumer = self._consumer("sg-api-stats")
        partitions = list(consumer.list_topics(topic, timeout=5).topics[topic].partitions)
        size = 0
        for p in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=5)
            size += max(high - low, 0)
        return size

    def close(self) -> None:
        for consumer in self._consumers.values():
            consumer.close()
        self._consumers.clear()