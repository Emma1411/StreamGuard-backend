import time

from confluent_kafka import TIMESTAMP_NOT_AVAILABLE

from core.config.topics import GROUP_METRICS, TOPIC_ALERTS, TOPIC_VALID
from core.repositories.consumer import AvroDecoder, build_consumer
from core.utils.logging import get_logger
from core.utils.metrics_server import start_metrics_server
from metrics.services.latency_service import LatencyService

log = get_logger("metrics")


def main() -> None:
    start_metrics_server(9108)
    consumer = build_consumer(GROUP_METRICS, [TOPIC_VALID, TOPIC_ALERTS], offset_reset="latest")
    decoder = AvroDecoder("alert")
    service = LatencyService()
    log.info("service metrics démarré (groupe %s, depuis la fin des topics)", GROUP_METRICS)

    try:
        while True:
            messages = consumer.consume(num_messages=1000, timeout=0.5)
            now = time.time()
            ages: list[float] = []

            for msg in messages:
                if msg.error():
                    log.error("erreur consumer : %s", msg.error())
                    continue
                if msg.topic() == TOPIC_VALID:
                    ts_type, ts = msg.timestamp()
                    if ts_type != TIMESTAMP_NOT_AVAILABLE and ts > 0:
                        ages.append(max(now - ts / 1000, 0.0))
                else:
                    try:
                        service.observe_alert(decoder.decode(msg))
                    except Exception as exc:  # noqa: BLE001
                        log.error("alerte illisible : %s", exc)

            if ages:
                service.observe_valid(ages)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()