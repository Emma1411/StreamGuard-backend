import argparse
import json
import re
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from eval.evaluate import load_alerts
from eval.evaluate_replay import find_gt

TRAVEL_RE = re.compile(r"(\d+) km en ([\d.]+) min \(≈ (\d+) km/h\)")


def pct(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, round(p / 100 * (len(ordered) - 1)))]


def bucket(value: float, edges: list[float]) -> str:
    if value < edges[0]:
        return f"< {edges[0]:g}"
    for low, high in zip(edges, edges[1:]):
        if value < high:
            return f"{low:g}-{high:g}"
    return f">= {edges[-1]:g}"


def summarize(label: str, rows: list[tuple[float, float, float]]) -> None:
    if not rows:
        print(f"\n{label} : aucune alerte")
        return
    km, minutes, kmh = ([r[i] for r in rows] for i in range(3))
    print(f"\n{label} : {len(rows)} alertes")
    print(f"  distance (km)    : médiane {pct(km, 50):.0f} | p90 {pct(km, 90):.0f}")
    print(f"  écart (minutes)  : médiane {pct(minutes, 50):.1f} | p90 {pct(minutes, 90):.1f}")
    print(f"  vitesse (km/h)   : médiane {pct(kmh, 50):.0f} | p90 {pct(kmh, 90):.0f}")
    for name, values, edges in (("écart", minutes, [1, 5, 15, 60]), ("distance", km, [150, 250, 500])):
        counts = Counter(bucket(v, edges) for v in values)
        print(f"  répartition {name:9}: " + " | ".join(f"{k}: {v / len(values):.0%}" for k, v in sorted(counts.items())))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--gt", help="vérité terrain du rejeu (défaut : le plus récent)")
    args = parser.parse_args()

    gt_path = find_gt(args.gt)
    fraud_ids = {json.loads(line)["transaction_id"] for line in gt_path.open(encoding="utf-8")}

    start = datetime.strptime(gt_path.stem.removeprefix("replay-"), "%Y%m%d-%H%M%S").astimezone()
    end = datetime.fromtimestamp(gt_path.stat().st_mtime, tz=timezone.utc) + timedelta(seconds=30)
    alerts, _, _ = load_alerts((start - timedelta(seconds=5), end))

    fraud_rows, normal_rows, per_account = [], [], Counter()
    for a in alerts:
        if a["rule"] != "IMPOSSIBLE_TRAVEL":
            continue
        m = TRAVEL_RE.search(a["reason"])
        if not m:
            continue
        row = (float(m.group(1)), float(m.group(2)), float(m.group(3)))
        (fraud_rows if a["transaction_id"] in fraud_ids else normal_rows).append(row)
        per_account[a["account_id"]] += 1

    print(f"vérité terrain : {gt_path.name}")
    summarize("IMPOSSIBLE_TRAVEL sur fraude", fraud_rows)
    summarize("IMPOSSIBLE_TRAVEL sur transactions normales", normal_rows)
    print(f"\ncomptes touchés : {len(per_account)} | les 5 plus touchés : {per_account.most_common(5)}")


if __name__ == "__main__":
    main()