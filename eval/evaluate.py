import argparse
import json
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GT_DIR = ROOT / "simulator" / "ground_truth"
ALERTS_DIR = ROOT / "data" / "out" / "alerts"
REPORT = ROOT / "eval" / "report.md"

RULES = ["VELOCITY", "AMOUNT_OUTLIER", "IMPOSSIBLE_TRAVEL", "CARD_TESTING"]


def find_gt(arg: str | None) -> Path:
    if arg:
        return Path(arg)
    files = sorted(GT_DIR.glob("run-*.jsonl"))
    if not files:
        raise SystemExit(f"aucune vérité terrain dans {GT_DIR}")
    return files[-1]


def load_gt(path: Path):
    triggers: dict[str, str] = {}
    accounts: set[str] = set()
    n_tx = 0
    with path.open(encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            n_tx += 1
            accounts.add(r["account_id"])
            if r["is_trigger"]:
                triggers[r["transaction_id"]] = r["rule"]
    return triggers, accounts, n_tx


def load_meta(gt_path: Path) -> dict:
    """Paramètres de la run, écrits par le simulateur à côté de la vérité terrain (s'il existe)."""
    meta_path = gt_path.with_suffix(".meta.json")
    return json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {}


def run_window(path: Path) -> tuple[datetime, datetime]:
    start = datetime.strptime(path.stem.removeprefix("run-"), "%Y%m%d-%H%M%S").astimezone()
    end = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc) + timedelta(seconds=30)
    return start - timedelta(seconds=5), end


def load_alerts(window: tuple[datetime, datetime] | None):
    seen: dict[str, dict] = {}
    raw_lines = 0
    for file in sorted(ALERTS_DIR.rglob("*.jsonl")):
        with file.open(encoding="utf-8") as f:
            for line in f:
                a = json.loads(line)
                raw_lines += 1
                if window:
                    produced = datetime.fromisoformat(a["produced_at"])
                    if not window[0] <= produced <= window[1]:
                        continue
                seen.setdefault(a["alert_id"], a)
    in_window = sum(1 for _ in seen)
    return list(seen.values()), raw_lines, in_window


def percentile(sorted_vals: list[float], p: float) -> float | None:
    if not sorted_vals:
        return None
    idx = min(len(sorted_vals) - 1, round(p / 100 * (len(sorted_vals) - 1)))
    return sorted_vals[idx]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--gt", help="fichier de vérité terrain (défaut : le plus récent)")
    parser.add_argument("--total-tx", type=int, default=0,
                        help="nombre total de messages envoyés (défaut : lu dans le fichier .meta.json de la run)")
    parser.add_argument("--no-window", action="store_true", help="ne pas filtrer les alertes par fenêtre de run")
    args = parser.parse_args()

    gt_path = find_gt(args.gt)
    triggers, gt_accounts, gt_tx = load_gt(gt_path)
    meta = load_meta(gt_path)
    total_tx = args.total_tx or meta.get("sent", 0)

    window = None if args.no_window else run_window(gt_path)
    alerts, raw_lines, unique = load_alerts(window)

    trigger_counts = Counter(triggers.values())
    tp, fp_normal, fp_fraud = Counter(), Counter(), Counter()

    for a in alerts:
        rule = a["rule"]
        if rule not in RULES:
            continue
        if triggers.get(a["transaction_id"]) == rule:
            tp[rule] += 1
        elif a["account_id"] in gt_accounts:
            fp_fraud[rule] += 1
        else:
            fp_normal[rule] += 1

    normal_tx = max(total_tx - gt_tx, 0)

    lines = [
        "# Évaluation du detector",
        "",
        f"- Vérité terrain : `{gt_path.name}` ({gt_tx} transactions de fraude, {len(triggers)} déclencheurs)",
        f"- Alertes uniques dans la fenêtre : {unique} (lignes lues, tous fichiers : {raw_lines})",
    ]
    if meta:
        lines.append(f"- Paramètres de la run : {meta.get('rate')} msg/s demandés, {meta.get('duration_s')} s, "
                     f"{meta.get('accounts'):,} comptes, fraudes {meta.get('fraud_ratio')}")
    if normal_tx:
        lines.append(f"- Transactions normales : {normal_tx:,}")
    else:
        lines.append("- Transactions normales : inconnues (passe --total-tx pour obtenir le taux de FP)")
    lines += [
        "",
        "| Règle | Attendues | VP | FN | FP (compte normal) | FP (compte fraude) | Précision | Rappel |"
        + (" FP / 10 000 tx normales |" if normal_tx else ""),
        "|---|---|---|---|---|---|---|---|" + ("---|" if normal_tx else ""),
    ]

    for rule in RULES:
        expected = trigger_counts[rule]
        fn = expected - tp[rule]
        fp = fp_normal[rule] + fp_fraud[rule]
        precision = f"{tp[rule] / (tp[rule] + fp):.1%}" if (tp[rule] + fp) else "n/a"
        recall = f"{tp[rule] / expected:.1%}" if expected else "n/a"
        row = (f"| {rule} | {expected} | {tp[rule]} | {fn} | {fp_normal[rule]} | "
               f"{fp_fraud[rule]} | {precision} | {recall} |")
        if normal_tx:
            row += f" {fp_normal[rule] / normal_tx * 10_000:.2f} |"
        lines.append(row)

    latencies = sorted(
        (datetime.fromisoformat(a["detected_at"]) - datetime.fromisoformat(a["produced_at"])).total_seconds() * 1000
        for a in alerts
    )
    if latencies:
        lines += [
            "",
            "Latence `detected_at − produced_at` (ms), toutes alertes de la fenêtre :",
            f"p50={percentile(latencies, 50):.0f} | p95={percentile(latencies, 95):.0f} | "
            f"p99={percentile(latencies, 99):.0f} | max={latencies[-1]:.0f}",
            "(elle inclut le lag si le pipeline n'a pas suivi le débit)",
        ]

    duplicates = raw_lines - unique if args.no_window else None
    if duplicates:
        lines += ["", f"Doublons d'`alert_id` dans les fichiers : {duplicates} (sink at-least-once, dédupliqués ici)"]

    report = "\n".join(lines) + "\n"
    REPORT.write_text(report, encoding="utf-8")
    print(report)
    print(f"rapport écrit : {REPORT}")


if __name__ == "__main__":
    main()