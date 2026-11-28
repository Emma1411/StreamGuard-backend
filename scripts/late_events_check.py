import json
import sys
import time
import urllib.parse
import urllib.request
import uuid
from datetime import timedelta

from core.config.topics import TOPIC_RAW
from core.repositories.producer import AvroProducer
from core.utils.hashing import hash_account_id
from core.utils.time import utc_now
from scripts.validator_check import make_tx

PROM = "http://localhost:9090"
N_LATE = 5
QUERY = 'sum(sg_events_total{component="detector",label="late_events_total"})'


def late_total() -> float:
    url = f"{PROM}/api/v1/query?query={urllib.parse.quote(QUERY)}"
    with urllib.request.urlopen(url, timeout=5) as resp:
        result = json.loads(resp.read())["data"]["result"]
    return float(result[0]["value"][1]) if result else 0.0


def main() -> None:
    try:
        before = late_total()
    except Exception as exc:  # noqa: BLE001
        sys.exit(f"Prometheus injoignable sur {PROM} : {exc} (make up-monitoring)")

    account = hash_account_id(f"late-{uuid.uuid4()}")
    now = utc_now()

    producer = AvroProducer("transaction")
    producer.produce(TOPIC_RAW, account, make_tx(account, event_time=now))
    for _ in range(N_LATE):
        producer.produce(TOPIC_RAW, account, make_tx(account, event_time=now - timedelta(seconds=90)))
    producer.flush()
    print(f"envoyé : 1 transaction à l'heure + {N_LATE} en retard de 90 s (grace period : 30 s)")

    time.sleep(15)  # scrape Prometheus toutes les 5 s + commits du pipeline
    observed = late_total() - before
    print(f"late_events_total : +{observed:.0f} (attendu +{N_LATE})")
    ok = observed == N_LATE
    print("RÉSULTAT :", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()