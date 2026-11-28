import time
from collections import defaultdict
from datetime import datetime
import sys
from core.config.topics import TOPIC_VALID
from core.repositories.consumer import AvroDecoder, build_consumer
from core.utils.time import to_ms
from eval.evaluate import RULES, find_gt, load_alerts, load_gt, run_window

WINDOW_MS = 60_000


def read_by_key(keys: set[bytes], idle_s: float = 10.0) -> dict[str, list[dict]]:
    consumer = build_consumer(f"fp-inspect-{time.time_ns()}", [TOPIC_VALID])
    decoder = AvroDecoder("transaction")
    found: dict[str, list[dict]] = defaultdict(list)
    last, got_any = time.time(), False
    try:
        while time.time() - last < (idle_s if got_any else 30.0):
            msgs = consumer.consume(num_messages=5000, timeout=1.0)
            if msgs:
                got_any, last = True, time.time()
            for m in msgs:
                if m.error() or m.key() not in keys:
                    continue
                tx = decoder.decode(m)
                found[m.key().decode()].append({
                    "tx_id": tx["transaction_id"],
                    "event_ms": to_ms(tx["event_time"]),
                    "produced_ms": to_ms(tx["produced_at"]),
                    "amount": float(tx["amount"]),
                    "partition": m.partition(),
                    "offset": m.offset(),
                })
    finally:
        consumer.close()
    return found


def main() -> None:
    gt_path = find_gt(None)
    triggers, _, _ = load_gt(gt_path)
    alerts, _, _ = load_alerts(run_window(gt_path))
    fps = [a for a in alerts if a["rule"] in RULES and triggers.get(a["transaction_id"]) != a["rule"]]
    by_account = {a["account_id"]: a for a in fps}
    print(f"vérité terrain : {gt_path.name} | faux positifs : {len(fps)} sur {len(by_account)} comptes")
    if not fps:
        sys.exit("aucune alerte lue dans data/out pour la fenêtre de cette run (dossier vidé ? restaure-le d'abord)")

    data = read_by_key({k.encode() for k in by_account})

    real, fewer, missing = [], [], []
    for account, alert in by_account.items():
        alert_ms = int(datetime.fromisoformat(alert["event_time"]).timestamp() * 1000)
        txs = sorted(data.get(account, []), key=lambda t: t["event_ms"])
        if not txs:
            missing.append(account)
            continue
        window = [t for t in txs if alert_ms - WINDOW_MS < t["event_ms"] <= alert_ms]
        distinct = {t["tx_id"] for t in window}
        (real if len(distinct) >= 6 else fewer).append((account, alert, txs, window))

    print(f"\ncomptes sans aucune transaction dans transactions.valid : {len(missing)}")
    print(f"comptes avec >= 6 transactions distinctes dans les 60 s avant l'alerte : {len(real)}")
    print(f"comptes avec < 6 transactions distinctes (le detector a compté plus que le topic) : {len(fewer)}")

    for label, group in (("RÉELLES (>= 6)", real), ("MOINS DE 6", fewer)):
        if not group:
            continue
        print(f"\n--- exemples {label} ---")
        for account, alert, txs, window in group[:4]:
            produced = [t["produced_ms"] for t in window]
            spread = (max(produced) - min(produced)) / 1000 if produced else 0
            print(f"compte {account[:10]}... | {len(txs)} transactions au total | fenêtre : {len(window)} "
                  f"| produites sur {spread:.1f} s | alerte : {alert['reason']}")
            for t in window:
                print(f"   event={t['event_ms'] % 86_400_000 / 1000:9.1f}s  produced={t['produced_ms'] % 86_400_000 / 1000:9.1f}s  "
                      f"{t['tx_id'][:8]}  {t['amount']:7.2f} $  p{t['partition']}/o{t['offset']}")

    if real and not fewer:
        print("\nLECTURE : les transactions existent, le detector a bien compté. Ces alertes sont des collisions "
              "statistiques (densité de comptes trop forte pour la fenêtre), pas un défaut du detector.")
    elif fewer and not real:
        print("\nLECTURE : le detector a compté plus de transactions que le topic n'en contient.")
    else:
        print("\nLECTURE : cas mixte, envoie-moi la sortie complète.")


if __name__ == "__main__":
    main()