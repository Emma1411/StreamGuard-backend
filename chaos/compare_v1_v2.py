import json
from collections import defaultdict

from chaos.common import admin, read_alerts
from core.config.topics import TOPIC_ALERTS
from eval.evaluate import GT_DIR, RULES


def latest_v2_topic() -> str:
    topics = sorted(t for t in admin().list_topics(timeout=10).topics if t.startswith("alerts.v2."))
    if not topics:
        raise SystemExit("aucun topic alerts.v2.* : lance make chaos-replay-v2 d'abord")
    return topics[-1]


def best_ground_truth(tx_ids: set[str]):
    best, best_n = None, 0
    for path in sorted(GT_DIR.glob("run-*.jsonl")):
        n = 0
        with path.open(encoding="utf-8") as f:
            for line in f:
                r = json.loads(line)
                if r["is_trigger"] and r["transaction_id"] in tx_ids:
                    n += 1
        if n > best_n:
            best, best_n = path, n
    return best, best_n


def load_truth(path) -> dict[str, dict[str, str]]:
    truth: dict[str, dict[str, str]] = defaultdict(dict)   # règle -> compte -> transaction attendue
    with path.open(encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            if r["is_trigger"]:
                truth[r["rule"]][r["account_id"]] = r["transaction_id"]
    return truth


def describe(label: str, alerts: list[dict], truth_rule: dict[str, str]) -> dict[str, set]:
    hits: dict[str, set] = {}
    other = 0
    for a in alerts:
        if a["account_id"] in truth_rule:
            hits.setdefault(a["account_id"], set()).add(a["transaction_id"])
        else:
            other += 1
    exact = sum(1 for acc, txs in hits.items() if truth_rule[acc] in txs)
    print(f"  {label}: {len(alerts)} alertes | {len(hits)} comptes injectés détectés "
          f"({exact} sur la transaction attendue) | {other} sur d'autres comptes")
    return hits


def main() -> None:
    v1 = {a["alert_id"]: a for a in read_alerts(TOPIC_ALERTS)}
    topic_v2 = latest_v2_topic()
    v2 = {a["alert_id"]: a for a in read_alerts(topic_v2)}

    tx_ids = {a["transaction_id"] for a in v1.values()} | {a["transaction_id"] for a in v2.values()}
    path, matched = best_ground_truth(tx_ids)
    if path is None:
        raise SystemExit("aucune vérité terrain ne correspond à ces alertes")
    truth = load_truth(path)

    print(f"v1 : topic alerts ({len(v1)} alertes) | v2 : {topic_v2} ({len(v2)} alertes)")
    print(f"vérité terrain retenue : {path.name} ({matched} déclencheurs retrouvés)\n")

    for rule in RULES:
        truth_rule = truth.get(rule, {})
        a1 = [a for a in v1.values() if a["rule"] == rule]
        a2 = [a for a in v2.values() if a["rule"] == rule]
        print(f"{rule} : {len(truth_rule)} instances injectées")
        h1 = describe("v1", a1, truth_rule)
        h2 = describe("v2", a2, truth_rule)
        both = h1.keys() & h2.keys()
        shifted = sum(1 for acc in both if h1[acc] != h2[acc])
        print(f"  comptes injectés détectés par les deux : {len(both)} | "
              f"dont alerte sur une autre transaction : {shifted}\n")


if __name__ == "__main__":
    main()