import os
import socket

from confluent_kafka.serialization import MessageField, SerializationContext
from quixstreams import Application

from core.config.settings import ROOT_DIR, get_settings
from core.config.topics import GROUP_DETECTOR, TOPIC_ALERTS, TOPIC_PROFILE, TOPIC_VALID
from core.repositories.schema_registry import build_deserializer
from core.utils.logging import get_logger
from core.utils.metrics_server import start_metrics_server
from core.utils.rate_logger import RateLogger
from detector.config.settings import load_rules_config
from detector.models.tx_view import TxView
from detector.services.alert_service import AlertService
from detector.services.detection_service import DetectionService
from detector.services.profile_service import ProfileService
from detector.services.state_service import load_state, save_state

log = get_logger("detector")

GROUP = os.getenv("DETECTOR_GROUP", GROUP_DETECTOR)
INSTANCE = os.getenv("INSTANCE_ID") or socket.gethostname()
ALERTS_TOPIC = os.getenv("DETECTOR_ALERTS_TOPIC", TOPIC_ALERTS)
PROFILE_TOPIC = os.getenv("DETECTOR_PROFILE_TOPIC", TOPIC_PROFILE)

cfg = load_rules_config()
runtime = cfg["runtime"]

detection = DetectionService(cfg, runtime["grace_seconds"])
alerts = AlertService(ALERTS_TOPIC)
profiles = ProfileService(runtime["profile_every_n"], PROFILE_TOPIC)
stats = RateLogger("detector", runtime["stats_log_interval_seconds"])

_deserializer = build_deserializer("transaction")
_ctx = SerializationContext(TOPIC_VALID, MessageField.VALUE)


def process(raw: bytes, state) -> dict:
    stats.count("tx")
    stats.tick()

    try:
        tx = TxView.from_avro(_deserializer(raw, _ctx))
    except Exception as exc:  # noqa: BLE001 - déjà validé en amont : ne devrait jamais arriver
        stats.count("decode_error")
        log.error("décodage impossible : %s", exc)
        return {"alerts": [], "profile": None}

    acct = load_state(state)
    outcome = detection.process(tx, acct)

    if outcome.late:
        stats.count("late_events_total")
        return {"alerts": [], "profile": None}

    save_state(state, acct)

    alert_payloads = []
    for d in outcome.detections:
        alert_payloads.append(alerts.build(tx, d))
        stats.count(f"alert:{d.rule.value}")

    profile = None
    if profiles.should_emit(acct, len(outcome.detections)):
        profile = profiles.build(tx.account_id, acct)

    return {"alerts": alert_payloads, "profile": profile}


def build_app() -> Application:
    app = Application(
        broker_address=get_settings().kafka_bootstrap_servers,
        consumer_group=GROUP,
        auto_offset_reset="earliest",
        processing_guarantee="exactly-once",
        commit_interval=runtime["commit_interval_seconds"],
        state_dir=str(ROOT_DIR / ".state" / f"{GROUP}-{INSTANCE}"),
        consumer_extra_config={"isolation.level": "read_committed"},
    )

    valid_topic = app.topic(TOPIC_VALID, value_deserializer="bytes")
    alerts_topic = app.topic(ALERTS_TOPIC, value_serializer="bytes")
    profile_topic = app.topic(PROFILE_TOPIC, value_serializer="bytes")

    sdf = app.dataframe(topic=valid_topic)
    sdf = sdf.apply(process, stateful=True)

    sdf.apply(lambda v: v["alerts"], expand=True).to_topic(alerts_topic)

    profile_sdf = sdf.filter(lambda v: v["profile"] is not None)
    profile_sdf.apply(lambda v: v["profile"]).to_topic(profile_topic)

    return app


def main() -> None:
    start_metrics_server(9102)
    log.info(
        "detector démarré | groupe=%s instance=%s | sorties=%s,%s | grace=%ss | commit=%ss",
        GROUP, INSTANCE, ALERTS_TOPIC, PROFILE_TOPIC,
        runtime["grace_seconds"], runtime["commit_interval_seconds"],
    )
    build_app().run()


if __name__ == "__main__":
    main()