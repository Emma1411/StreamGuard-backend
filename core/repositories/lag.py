import time
from dataclasses import dataclass

from confluent_kafka import Consumer, KafkaException, TopicPartition

from core.config.settings import get_settings


@dataclass(frozen=True)
class LagSample:
    ts: float
    lag: int
    committed: int
    end: int


class LagProbe:
    """
    Mesure le lag d'un groupe sans le rejoindre.

    IMPORTANT : Consumer.committed() lit les offsets du groupe du consumer qui l'appelle (group.id).
    La sonde doit donc utiliser le MÊME group.id que le groupe surveillé. Sans subscribe(), elle ne
    rejoint pas le groupe, ne provoque aucun rééquilibrage et ne modifie aucun offset.
    """

    def __init__(self, group: str, topic: str):
        self.group = group
        self.topic = topic
        self._closed = False

        self._consumer = Consumer({
            "bootstrap.servers": get_settings().kafka_bootstrap_servers,
            "group.id": group,  # le groupe surveillé, et non un groupe de diagnostic
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "enable.partition.eof": False,
            "socket.timeout.ms": 15000,
            "allow.auto.create.topics": False,
        })

        try:
            metadata = self._consumer.list_topics(topic, timeout=15)
            topic_metadata = metadata.topics.get(topic)
            if topic_metadata is None:
                raise RuntimeError(f"Topic Kafka introuvable : {topic}")
            if topic_metadata.error is not None:
                raise RuntimeError(f"Erreur metadata Kafka : {topic_metadata.error}")
            self.partitions = sorted(topic_metadata.partitions.keys())
            if not self.partitions:
                raise RuntimeError(f"Aucune partition trouvée pour {topic}")
            self._tps = [TopicPartition(topic, p) for p in self.partitions]
        except Exception:
            self.close()
            raise

    def sample(self) -> LagSample:
        for attempt in range(4):
            try:
                committed_by_partition = {
                    tp.partition: tp.offset
                    for tp in self._consumer.committed(self._tps, timeout=15)
                }

                lag = committed_total = end_total = 0
                for partition in self.partitions:
                    low, high = self._consumer.get_watermark_offsets(
                        TopicPartition(self.topic, partition), timeout=15, cached=False
                    )
                    offset = committed_by_partition.get(partition, -1)
                    current = offset if offset >= 0 else low  # aucun offset validé : début du log

                    lag += max(high - current, 0)
                    committed_total += current
                    end_total += high

                return LagSample(ts=time.time(), lag=lag, committed=committed_total, end=end_total)

            except (KafkaException, TimeoutError) as exc:
                if attempt == 3:
                    raise
                delay = 0.5 * (2 ** attempt)
                print(f"[LagProbe] erreur Kafka ({self.group}/{self.topic}), "
                      f"nouvel essai {attempt + 1}/3 dans {delay}s : {exc}")
                time.sleep(delay)

        raise RuntimeError(f"Impossible de mesurer le lag pour {self.group}/{self.topic}")

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._consumer.close()

    def __enter__(self) -> "LagProbe":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()


def wait_drained(
    probe: LagProbe,
    tolerance: int = 24,
    stable: int = 3,
    interval: float = 1.0,
    timeout_s: float = 900,
    verbose: bool = True,
) -> LagSample:
    """
    Attend lag <= tolerance pendant `stable` relevés consécutifs. La tolérance existe parce que les
    marqueurs de transaction (exactly-once) laissent environ 1 offset de lag par partition.
    """
    ok = n = 0
    last: LagSample | None = None
    deadline = time.monotonic() + timeout_s

    while time.monotonic() < deadline:
        last = probe.sample()
        ok = ok + 1 if last.lag <= tolerance else 0

        if verbose and n % 5 == 0:
            print(f"[LagProbe] group={probe.group} topic={probe.topic} lag={last.lag} "
                  f"committed={last.committed} end={last.end} stable={ok}/{stable}")
        n += 1

        if ok >= stable:
            return last
        time.sleep(interval)

    raise TimeoutError(
        f"Lag non résorbé : {probe.group} sur {probe.topic} (tolérance={tolerance}, dernier relevé : {last})"
    )