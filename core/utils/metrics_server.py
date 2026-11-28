import os

from prometheus_client import start_http_server

from core.utils.logging import get_logger

log = get_logger("metrics_server")


def start_metrics_server(default_port: int | None = None) -> None:
    """Expose /metrics. METRICS_PORT surcharge le port ; METRICS_PORT=0 désactive."""
    raw = os.getenv("METRICS_PORT")
    port = int(raw) if raw else default_port
    if not port:
        return
    try:
        start_http_server(port)
        log.info("exporter Prometheus sur :%d/metrics", port)
    except OSError as exc:
        log.warning("exporter indisponible sur :%d (%s)", port, exc)