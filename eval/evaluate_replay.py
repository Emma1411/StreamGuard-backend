import argparse
import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from eval.evaluate import GT_DIR, ROOT, load_alerts

REPORT = ROOT / "eval" / "report_replay.md"


def find_gt(arg: str | None) -> Path:
    if arg:
        return Path(arg)
    files = sorted(GT_DIR.glob("replay-*.jsonl"))
    if not files:
        raise SystemExit(f"aucune vérité terrain de rejeu dans {GT_DIR}")
    return files[-1]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--gt")
    parser.add_argument("--no-window", action="store_true")
    args = parser.parse_args()

    gt_path = find_gt(args.gt)
    meta = json.loads(gt_path.with_suffix(".meta.json").read_text(encoding="utf-8"))
    fraud_ids = {json.loads(line)["transaction_id"] for line in gt_path.open(encoding="utf-8")}
    rows, frauds = meta["rows"], len(fraud_ids)

    window = None
    if not args.no_window:
        start = datetime.strptime(gt_path.stem.removeprefix("replay-"), "%Y%m%d-%H%M%S").astimezone()
        end = datetime.fromtimestamp(gt_path.stat().st_mtime, tz=timezone.utc) + timedelta(seconds=30)
        window = (start - timedelta(seconds=5), end)

    alerts, raw_lines, unique = load_alerts(window)

    total = defaultdict(int)
    on_fraud = defaultdict(int)
    fraud_hit: dict[str, set] = defaultdict(set)
    flagged_any: set[str] = set()
    fraud_hit_any: set[str] = set()

    for a in alerts:
        rule, tx = a["rule"], a["transaction_id"]
        total[rule] += 1
        flagged_any.add(tx)
        if tx in fraud_ids:
            on_fraud[rule] += 1
            fraud_hit[rule].add(tx)
            fraud_hit_any.add(tx)

    normal = max(rows - frauds, 1)
    false_flagged = len(flagged_any) - len(fraud_hit_any)

    lines = [
        "# Évaluation du rejeu (jeu public Sparkov)",
        "",
        f"- Source : `{meta['source']}` | {rows:,} transactions | {frauds:,} fraudes ({frauds / max(rows, 1):.2%})",
        f"- Alertes uniques dans la fenêtre : {unique:,}",
        "",
        "| Règle | Alertes | Sur fraude | Précision | Fraudes détectées | Rappel |",
        "|---|---|---|---|---|---|",
    ]
    for rule in sorted(total):
        precision = on_fraud[rule] / total[rule]
        recall = len(fraud_hit[rule]) / max(frauds, 1)
        lines.append(f"| {rule} | {total[rule]:,} | {on_fraud[rule]:,} | {precision:.1%} | "
                     f"{len(fraud_hit[rule]):,} | {recall:.1%} |")

    overall_precision = len(fraud_hit_any) / len(flagged_any) if flagged_any else 0.0
    lines += [
        "",
        "**Toutes règles confondues (niveau transaction)**",
        f"- Rappel : {len(fraud_hit_any) / max(frauds, 1):.1%} ({len(fraud_hit_any):,} / {frauds:,})",
        f"- Précision : {overall_precision:.1%}",
        f"- Fausses alertes : {false_flagged / normal * 10_000:.1f} pour 10 000 transactions normales",
        "",
        "Les motifs de fraude du jeu sont propres à son générateur : un rappel faible pour les "
        "règles de vélocité, de voyage impossible ou de card testing est attendu et doit être dit tel quel.",
    ]

    report = "\n".join(lines) + "\n"
    REPORT.write_text(report, encoding="utf-8")
    print(report)
    print(f"rapport écrit : {REPORT}")


if __name__ == "__main__":
    main()