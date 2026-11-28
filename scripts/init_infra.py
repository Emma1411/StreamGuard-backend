import time

from core.repositories.kafka_admin import ensure_topics
from core.repositories.schema_registry import register_all
from core.utils.logging import get_logger

log = get_logger("init")


def main() -> None:
    for attempt in range(1, 31):
        try:
            ensure_topics()
            register_all()
            log.info("topics et schémas prêts")
            return
        except Exception as exc:  # noqa: BLE001
            log.warning("infrastructure pas prête (%d/30) : %s", attempt, exc)
            time.sleep(3)
    raise SystemExit("initialisation impossible")


if __name__ == "__main__":
    main()