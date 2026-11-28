import os
import time
from pathlib import Path

from confluent_kafka import KafkaException

from core.config.settings import ROOT_DIR
from core.config.topics import GROUP_SINK, TOPIC_ALERTS, TOPIC_DLQ
from core.repositories.consumer import AvroDecoder, build_consumer
from core.utils.logging import get_logger
from core.utils.rate_logger import RateLogger
from core.utils.time import from_ms, utc_now
from sink.services.file_writer_service import FileWriterService
from core.utils.metrics_server import start_metrics_server

log = get_logger("sink")

GROUP = os.getenv("SINK_GROUP", GROUP_SINK)
INSTANCE = os.getenv("INSTANCE_ID", "0")
OUT_DIR = Path(os.getenv("SINK_OUT_DIR", ROOT_DIR / "data" / "out"))

FLUSH_EVERY_MSGS = 1000
FLUSH_EVERY_SECONDS = 2.0


def dlq_record(msg) -> tuple:
    headers = {k: v for k, v in (msg.headers() or [])}
    rejected_ms = int(headers.get("rejected_at", b"0") or 0)
    ts = from_ms(rejected_ms) if rejected_ms else utc_now()
    key = msg.key()
    record = {
        "key": key.decode("utf-8", errors="replace") if key else None,
        "reason": headers.get("reason", b"").decode(),
        "detail": headers.get("detail", b"").decode(errors="replace"),
        "source_topic": headers.get("source_topic", b"").decode(),
        "source_partition": int(headers.get("source_partition", b"-1")),
        "source_offset": int(headers.get("source_offset", b"-1")),
        "rejected_at": ts,
        "payload_b64": msg.value(),  # octets d'origine, encodés en base64 à l'écriture
    }
    return ts, record


def main() -> None:
    start_metrics_server(9103)
    consumer = build_consumer(GROUP, [TOPIC_ALERTS, TOPIC_DLQ])
    alert_decoder = AvroDecoder("alert")
    writer = FileWriterService(OUT_DIR, INSTANCE)
    stats = RateLogger("sink", 5)

    log.info("sink démarré | groupe=%s | sortie=%s", GROUP, OUT_DIR)

    pending = 0
    last_flush = time.monotonic()

    def flush_and_commit() -> None:
        nonlocal pending, last_flush
        if pending > 0:
            writer.flush()  # disque d'abord, offsets ensuite
            try:
                consumer.commit(asynchronous=False)
            except KafkaException as exc:
                log.warning("commit impossible : %s", exc)
            pending = 0
        last_flush = time.monotonic()

    try:
        while True:
            msg = consumer.poll(0.5)

            if msg is not None and not msg.error():
                try:
                    if msg.topic() == TOPIC_ALERTS:
                        record = alert_decoder.decode(msg)
                        writer.write("alerts", record["detected_at"], record)
                        stats.count("alerts")
                    else:
                        ts, record = dlq_record(msg)
                        writer.write("dlq", ts, record)
                        stats.count("dlq")
                    stats.count("tx")
                    pending += 1
                except Exception as exc:  # noqa: BLE001
                    stats.count("sink_errors")
                    log.error("message ignoré (%s offset=%s) : %s", msg.topic(), msg.offset(), exc)
            elif msg is not None:
                log.error("erreur consumer : %s", msg.error())

            stats.tick()
            if pending >= FLUSH_EVERY_MSGS or time.monotonic() - last_flush >= FLUSH_EVERY_SECONDS:
                flush_and_commit()
    except KeyboardInterrupt:
        log.info("arrêt demandé")
    finally:
        flush_and_commit()
        writer.close()
        consumer.close()


if __name__ == "__main__":
    main()