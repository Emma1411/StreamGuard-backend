import os
import socket

from quixstreams import Application, message_context

from core.config.settings import ROOT_DIR, get_settings
from core.config.topics import GROUP_VALIDATOR, TOPIC_DLQ, TOPIC_RAW, TOPIC_VALID
from core.models.enums import RejectReason
from core.utils.logging import get_logger
from core.utils.metrics_server import start_metrics_server
from core.utils.rate_logger import RateLogger
from core.utils.time import now_ms
from validator.config.settings import load_validation_config
from validator.services.dedup_service import is_duplicate
from validator.services.validation_service import ValidationResult, ValidationService

log = get_logger("validator")
cfg = load_validation_config()

GROUP = os.getenv("VALIDATOR_GROUP", GROUP_VALIDATOR)
INSTANCE = os.getenv("INSTANCE_ID") or socket.gethostname()

service = ValidationService(cfg["max_future_minutes"])
DEDUP_TTL_MS = int(cfg["dedup_ttl_minutes"] * 60 * 1000)
stats = RateLogger("validator", cfg["stats_log_interval_seconds"])


def process(raw: bytes | None, state) -> dict:
    ctx = message_context()

    result = service.validate(raw)
    if result.ok and is_duplicate(state, result.transaction_id, result.event_ms, DEDUP_TTL_MS):
        result = ValidationResult(
            ok=False,
            reason=RejectReason.DUPLICATE,
            detail=f"transaction_id={result.transaction_id}",
        )

    stats.count("tx")
    stats.count("VALID" if result.ok else result.reason.value)
    stats.tick()

    return {
        "ok": result.ok,
        "raw": raw or b"",
        "reason": result.reason.value if result.reason else "",
        "detail": result.detail,
        "topic": ctx.topic,
        "partition": ctx.partition,
        "offset": ctx.offset,
    }


def dlq_headers(value, key, timestamp, headers):
    return [
        ("reason", value["reason"].encode()),
        ("detail", value["detail"].encode()[:500]),
        ("source_topic", value["topic"].encode()),
        ("source_partition", str(value["partition"]).encode()),
        ("source_offset", str(value["offset"]).encode()),
        ("rejected_at", str(now_ms()).encode()),
    ]


def build_app() -> Application:
    app = Application(
        broker_address=get_settings().kafka_bootstrap_servers,
        consumer_group=GROUP,
        auto_offset_reset="earliest",
        processing_guarantee="exactly-once",
        commit_interval=cfg["commit_interval_seconds"],
        state_dir=str(ROOT_DIR / ".state" / f"{GROUP}-{INSTANCE}"),
    )

    raw_topic = app.topic(TOPIC_RAW, value_deserializer="bytes")
    valid_topic = app.topic(TOPIC_VALID, value_serializer="bytes")
    dlq_topic = app.topic(TOPIC_DLQ, value_serializer="bytes")

    sdf = app.dataframe(topic=raw_topic)
    sdf = sdf.apply(process, stateful=True)

    valid = sdf.filter(lambda v: v["ok"]).apply(lambda v: v["raw"])
    valid.to_topic(valid_topic)

    rejected = sdf.filter(lambda v: not v["ok"])
    rejected = rejected.set_headers(dlq_headers)
    rejected = rejected.apply(lambda v: v["raw"])
    rejected.to_topic(dlq_topic)

    return app


def main() -> None:
    start_metrics_server(9101)
    log.info(
        "validator démarré | groupe=%s instance=%s | exactly-once | commit_interval=%ss",
        GROUP, INSTANCE, cfg["commit_interval_seconds"],
    )
    build_app().run()


if __name__ == "__main__":
    main()