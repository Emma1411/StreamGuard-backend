from prometheus_client import Counter, Histogram

BUCKETS = (0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60)


class LatencyService:
    def __init__(self) -> None:
        self._alerts = Counter("sg_alerts", "Alertes observées", ["rule"])
        self._alert_latency = Histogram(
            "sg_alert_latency_seconds", "detected_at - produced_at", buckets=BUCKETS
        )
        self._valid = Counter("sg_valid_tx", "Transactions lues dans transactions.valid")
        self._record_age = Histogram(
            "sg_valid_record_age_seconds",
            "Âge de l'enregistrement dans transactions.valid à la lecture "
            "(l'horodatage d'origine est conservé par le validator)",
            buckets=BUCKETS,
        )

    def observe_alert(self, alert: dict) -> None:
        self._alerts.labels(alert["rule"]).inc()
        latency = (alert["detected_at"] - alert["produced_at"]).total_seconds()
        self._alert_latency.observe(max(latency, 0.0))

    def observe_valid(self, ages: list[float]) -> None:
        self._valid.inc(len(ages))
        for age in ages:
            self._record_age.observe(age)