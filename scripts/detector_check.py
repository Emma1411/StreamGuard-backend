import time
from collections import defaultdict
import sys
from core.config.topics import TOPIC_ALERTS, TOPIC_RAW
from core.repositories.consumer import AvroDecoder, build_consumer
from core.repositories.producer import AvroProducer
from core.utils.hashing import make_alert_id
from simulator.generate import World
from simulator.scenarios import card_testing, outlier, travel, velocity

SCENARIOS = {
    "VELOCITY": velocity,
    "IMPOSSIBLE_TRAVEL": travel,
    "CARD_TESTING": card_testing,
    "AMOUNT_OUTLIER": outlier,
}

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

def main() -> None:
    run = int(time.time())
    consumer = build_consumer(f"detector-check-{run}", [TOPIC_ALERTS])
    decoder = AvroDecoder("alert")

    world = World(n_accounts=100, n_merchants=500, seed=run)
    now_ms = int(time.time() * 1000)

    producer = AvroProducer("transaction")
    expected: dict[tuple[str, str], str] = {}   # (account_id, rule) -> transaction_id attendu
    victims: set[str] = set()

    for rule, module in SCENARIOS.items():
        inst = module.build(world, now_ms)
        for item in inst.items:
            tx = item.tx
            victims.add(tx["account_id"])
            producer.produce(TOPIC_RAW, tx["account_id"], tx)
            if item.is_trigger:
                expected[(tx["account_id"], rule)] = tx["transaction_id"]
    producer.flush()
    print(f"envoyé : {len(SCENARIOS)} scénarios, alertes attendues : {len(expected)}")

    got: dict[tuple[str, str], list[dict]] = defaultdict(list)
    deadline = time.time() + 60
    while time.time() < deadline:
        msg = consumer.poll(0.5)
        if msg is None or msg.error():
            continue
        alert = decoder.decode(msg)
        if alert["account_id"] in victims:
            got[(alert["account_id"], alert["rule"])].append(alert)
        if len(got) >= len(expected):
            deadline = min(deadline, time.time() + 5)  # laisse arriver d'éventuels surplus
    consumer.close()

    ok = True
    for (account, rule), tx_id in expected.items():
        alerts = got.get((account, rule), [])
        good = (
            len(alerts) == 1
            and alerts[0]["transaction_id"] == tx_id
            and alerts[0]["alert_id"] == make_alert_id(tx_id, rule)
        )
        ok &= good
        status = "OK  " if good else "FAIL"
        detail = f"score={alerts[0]['score']:.2f} | {alerts[0]['reason']}" if alerts else "aucune alerte"
        print(f"[{status}] {rule:<18} alertes={len(alerts)}  {detail}")

    extras = [k for k in got if k not in expected]
    if extras:
        ok = False
        for account, rule in extras:
            print(f"[FAIL] alerte inattendue : {rule} sur {account[:12]}... ({len(got[(account, rule)])})")

    print("RÉSULTAT :", "PASS" if ok else "FAIL")
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()