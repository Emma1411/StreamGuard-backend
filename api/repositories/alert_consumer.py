import asyncio
import time
from collections.abc import Callable

from aiokafka import AIOKafkaConsumer
from confluent_kafka.serialization import MessageField, SerializationContext

from core.config.settings import get_settings
from core.config.topics import GROUP_DASHBOARD, TOPIC_ALERTS
from core.models.alert import Alert
from core.repositories.schema_registry import build_deserializer
from core.utils.logging import get_logger

log = get_logger("api.alerts")


class AlertConsumer:
    """Consumer du groupe sg-dashboard sur `alerts` (latest, read_committed)."""

    def __init__(self, on_alert: Callable[[dict, float], None]):
        self._on_alert = on_alert
        self._deserializer = build_deserializer("alert")
        self._ctx = SerializationContext(TOPIC_ALERTS, MessageField.VALUE)
        self.running = False
        self.last_message_at: float | None = None

    async def run(self) -> None:
        while True:
            consumer = AIOKafkaConsumer(
                TOPIC_ALERTS,
                bootstrap_servers=get_settings().kafka_bootstrap_servers,
                group_id=GROUP_DASHBOARD,
                auto_offset_reset="latest",
                enable_auto_commit=True,
                isolation_level="read_committed",
            )
            try:
                await consumer.start()
                self.running = True
                log.info("consumer alerts démarré (groupe %s)", GROUP_DASHBOARD)
                async for msg in consumer:
                    self.last_message_at = time.monotonic()
                    try:
                        alert = Alert.model_validate(self._deserializer(msg.value, self._ctx))
                    except Exception as exc:  # noqa: BLE001
                        log.error("alerte illisible (offset=%s) : %s", msg.offset, exc)
                        continue
                    latency_ms = (alert.detected_at - alert.produced_at).total_seconds() * 1000
                    self._on_alert(alert.model_dump(mode="json"), latency_ms)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                log.error("consumer alerts : %s (nouvel essai dans 3 s)", exc)
            finally:
                self.running = False
                try:
                    await consumer.stop()
                except Exception:  # noqa: BLE001
                    pass
            await asyncio.sleep(3)