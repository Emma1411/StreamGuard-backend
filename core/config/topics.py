from dataclasses import dataclass, field

from core.config.settings import Settings

TOPIC_RAW = "transactions.raw"
TOPIC_VALID = "transactions.valid"
TOPIC_DLQ = "transactions.dlq"
TOPIC_PROFILE = "account.profile"
TOPIC_ALERTS = "alerts"

GROUP_VALIDATOR = "sg-validator"
GROUP_DETECTOR = "sg-detector"
GROUP_METRICS = "sg-metrics"
GROUP_SINK = "sg-sink"
GROUP_DASHBOARD = "sg-dashboard"

MS_3_DAYS = 3 * 24 * 3600 * 1000
MS_14_DAYS = 14 * 24 * 3600 * 1000


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    replication_factor: int
    config: dict[str, str] = field(default_factory=dict)


def build_topic_specs(s: Settings) -> list[TopicSpec]:
    rf = s.kafka_replication_factor
    isr = str(s.kafka_min_insync_replicas)
    p = s.kafka_partitions

    return [
        TopicSpec(TOPIC_RAW, p, rf, {"retention.ms": str(MS_3_DAYS), "min.insync.replicas": isr}),
        TopicSpec(TOPIC_VALID, p, rf, {"retention.ms": str(MS_3_DAYS), "min.insync.replicas": isr}),
        TopicSpec(TOPIC_DLQ, 1, rf, {"retention.ms": str(MS_14_DAYS), "min.insync.replicas": isr}),
        TopicSpec(TOPIC_PROFILE, p, rf, {"cleanup.policy": "compact", "min.insync.replicas": isr}),
        TopicSpec(TOPIC_ALERTS, s.alerts_partitions, rf,
                  {"retention.ms": str(MS_14_DAYS), "min.insync.replicas": isr}),
    ]