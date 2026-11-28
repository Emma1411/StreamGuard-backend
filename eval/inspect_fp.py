import argparse
import math
from collections import Counter
import json

from eval.evaluate import RULES, find_gt, load_alerts, load_gt, run_window


def poisson_tail(lam: float, k: int) -> float:
    """P(N >= k) pour N ~ Poisson(lam)."""
    return 1 - sum(math.exp(-lam) * lam**i / math.factorial(i) for i in range(k))


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--accounts", type=int, default=0, help="nombre de comptes de la run (log du simulateur)")
    p.add_argument("--rate", type=int, default=0)
    p.add_argument("--duration", type=int, default=60)
    args = p.parse_args()

    gt_path = find_gt(None)
    triggers, gt_accounts, _ = load_gt(gt_path)
    alerts, _, _ = load_alerts(run_window(gt_path))

    fps = [a for a in alerts if a["rule"] in RULES and triggers.get(a["transaction_id"]) != a["rule"]]
    fps.sort(key=lambda a: a["produced_at"])
    print(f"vérité terrain : {gt_path.name} | faux positifs : {len(fps)}")
    print("par règle   :", dict(Counter(a["rule"] for a in fps)))
    print("sur compte de fraude :", sum(a["account_id"] in gt_accounts for a in fps))
    per_account = Counter(a["account_id"] for a in fps)
    print("comptes distincts    :", len(per_account), "| max alertes par compte :", max(per_account.values(), default=0))

    if fps:
        print(f"\nproduced_at : premier {fps[0]['produced_at']} | dernier {fps[-1]['produced_at']}")
        print("\nraisons les plus fréquentes :")
        for reason, n in Counter(a["reason"] for a in fps).most_common(5):
            print(f"  {n:>3} × {reason}")

    meta_path = gt_path.with_suffix(".meta.json")
    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {}
    accounts = args.accounts or meta.get("accounts", 0)
    seconds = meta.get("seconds") or args.duration
    rate = args.rate or meta.get("rate", 0)

    if accounts and rate and seconds:
        window = min(seconds, 60)  # une run plus courte qu'une fenêtre = la run entière
        lam = rate * window / accounts
        expected = accounts * poisson_tail(lam, 6) * max(1.0, seconds / 60)
        print(f"\nPoisson : λ = {lam:.2f} tx/compte/fenêtre ({window:.0f} s) -> environ {expected:.1f} "
              "fausses alertes de vélocité attendues par pur hasard (ordre de grandeur)")

if __name__ == "__main__":
    main()