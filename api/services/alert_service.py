import asyncio
import time
from collections import Counter, deque

from api.utils.percentile import percentile


class AlertHub:
    """Mémoire des dernières alertes + diffusion vers les clients SSE (une Queue par client)."""

    def __init__(self, max_recent: int, queue_size: int, latency_samples: int):
        self._recent: deque[tuple[int, dict]] = deque(maxlen=max_recent)
        self._latencies: deque[float] = deque(maxlen=latency_samples)
        self._arrivals: deque[float] = deque()
        self._subscribers: set[asyncio.Queue] = set()
        self._queue_size = queue_size
        self._seq = 0
        self.total = 0
        self.by_rule: Counter = Counter()
        self.dropped_sse = 0

    def publish(self, alert: dict, latency_ms: float) -> None:
        self._seq += 1
        entry = (self._seq, alert)
        self._recent.append(entry)
        self._latencies.append(latency_ms)
        self._arrivals.append(time.monotonic())
        self.total += 1
        self.by_rule[alert["rule"]] += 1

        for queue in list(self._subscribers):
            try:
                queue.put_nowait(entry)
            except asyncio.QueueFull:
                self.dropped_sse += 1  # client trop lent : on ne bloque pas les autres

    def subscribe(self) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(maxsize=self._queue_size)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue) -> None:
        self._subscribers.discard(queue)

    @property
    def client_count(self) -> int:
        return len(self._subscribers)

    @staticmethod
    def _matches(alert: dict, rule: str | None, min_score: float, account_id: str | None = None) -> bool:
        if rule and alert["rule"] != rule:
            return False
        if account_id and alert["account_id"] != account_id:
            return False
        return alert["score"] >= min_score

    def recent(self, limit: int, rule: str | None = None, min_score: float = 0.0,
               account_id: str | None = None) -> list[dict]:
        out: list[dict] = []
        for seq, alert in reversed(self._recent):  # plus récentes d'abord
            if self._matches(alert, rule, min_score, account_id):
                out.append({"seq": seq, **alert})
                if len(out) >= limit:
                    break
        return out

    def replay_after(self, last_seq: int, rule: str | None, min_score: float) -> list[tuple[int, dict]]:
        return [
            (seq, alert) for seq, alert in self._recent
            if seq > last_seq and self._matches(alert, rule, min_score)
        ]

    def per_minute(self) -> int:
        cutoff = time.monotonic() - 60
        while self._arrivals and self._arrivals[0] < cutoff:
            self._arrivals.popleft()
        return len(self._arrivals)

    def latency_percentiles(self) -> dict:
        values = sorted(self._latencies)
        if not values:
            return {"samples": 0}
        return {
            "samples": len(values),
            "p50": round(percentile(values, 50)),
            "p95": round(percentile(values, 95)),
            "p99": round(percentile(values, 99)),
        }