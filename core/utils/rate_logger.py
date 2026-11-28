import time
from collections import Counter

from prometheus_client import Counter as PromCounter

from core.utils.logging import get_logger

_EVENTS = PromCounter(
    "sg_events_total", "Événements comptés par composant", ["component", "label"]
)


class RateLogger:
    """Compteurs loggés périodiquement et exportés (sg_events_total{component,label})."""

    def __init__(self, name: str, interval_s: float):
        self._name = name
        self._log = get_logger(name)
        self._interval = interval_s
        self.counts: Counter = Counter()
        self._children: dict = {}
        self._last = time.monotonic()
        self._last_total = 0

    def count(self, label: str, n: int = 1) -> None:
        self.counts[label] += n
        child = self._children.get(label)
        if child is None:
            child = _EVENTS.labels(self._name, label)
            self._children[label] = child
        child.inc(n)

    def tick(self) -> None:
        now = time.monotonic()
        if now - self._last >= self._interval:
            total = self.counts["tx"]
            rate = (total - self._last_total) / (now - self._last)
            self._log.info("%.0f msg/s | %s", rate, dict(self.counts))
            self._last, self._last_total = now, total