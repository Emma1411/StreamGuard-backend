import asyncio
import time

from api.repositories.lag_reader import LagReader
from api.repositories.profile_table import ProfileTable
from api.services.alert_service import AlertHub
from core.config.topics import GROUP_DETECTOR, GROUP_VALIDATOR, TOPIC_DLQ, TOPIC_RAW, TOPIC_VALID
from core.utils.logging import get_logger

log = get_logger("api.stats")

STAGES = (
    ("validator", GROUP_VALIDATOR, TOPIC_RAW),
    ("detector", GROUP_DETECTOR, TOPIC_VALID),
)


class StatsService:
    def __init__(self, hub: AlertHub, table: ProfileTable, reader: LagReader, interval_s: float):
        self._hub = hub
        self._table = table
        self._reader = reader
        self._interval = interval_s
        self._previous: dict[str, tuple[float, int]] = {}
        self._pipeline: dict = {}
        self._dlq_offsets: int | None = None

    async def run(self) -> None:
        while True:
            try:
                await self._sample()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                log.warning("échantillonnage impossible : %s", exc)
            await asyncio.sleep(self._interval)

    async def _sample(self) -> None:
        pipeline: dict = {}
        for name, group, topic in STAGES:
            sample = await asyncio.to_thread(self._reader.sample, group, topic)
            now = time.monotonic()
            rate = None
            previous = self._previous.get(name)
            if previous and now - previous[0] > 0.5:
                rate = (sample["committed_total"] - previous[1]) / (now - previous[0])
            self._previous[name] = (now, sample["committed_total"])
            pipeline[name] = {
                "topic": topic,
                "lag": sample["lag"],
                "rate_msg_s": round(rate) if rate is not None else None,
            }
        self._pipeline = pipeline
        self._dlq_offsets = await asyncio.to_thread(self._reader.topic_size, TOPIC_DLQ)

    def snapshot(self) -> dict:
        return {
            "alerts_total": self._hub.total,
            "alerts_per_minute": self._hub.per_minute(),
            "alerts_by_rule": dict(self._hub.by_rule),
            "alert_latency_ms": self._hub.latency_percentiles(),
            "sse_clients": self._hub.client_count,
            "sse_dropped": self._hub.dropped_sse,
            "profiles": self._table.size,
            "pipeline": self._pipeline,
            "dlq_offsets_approx": self._dlq_offsets,
        }