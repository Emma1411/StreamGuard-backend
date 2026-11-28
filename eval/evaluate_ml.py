import argparse
import json
from pathlib import Path

from core.utils.sparkov import SparkovReader
from eval.evaluate import ROOT, load_alerts

REPORT = ROOT / "eval" / "report_ml.md"
MODEL = ROOT / "ml" / "artifacts" / "model.json"
CORE_RULES = ["VELOCITY", "AMOUNT_OUTLIER", "IMPOSSIBLE_TRAVEL", "CARD_TESTING"]


def load_test_set(csv_path: str, start_index: int) -> tuple[set[str], set[str], int]:
    reader = SparkovReader(csv_path)
    test_ids: set[str] = set()
    fraud_ids: set[str] = set()
    total = 0
    for index, row in enumerate(reader.rows()):
        total = index + 1
        if index >= start_index:
            test_ids.add(row.transaction_id)
            if row.is_fraud:
                fraud_ids.add(row.transaction_id)
    return test_ids, fraud_ids, total


def score(flagged: set[str], frauds: set[str], normals: int) -> dict:
    tp = len(flagged & frauds)
    fp = len(flagged - frauds)
    return {
        "alerts": len(flagged),
        "tp": tp,
        "precision": tp / (tp + fp) if tp + fp else None,
        "recall": tp / len(frauds) if frauds else None,
        "fp_per_10k": fp / normals * 10_000 if normals else None,
    }


def fmt(value: float | None, pct: bool = False) -> str:
    if value is None:
        return "n/a"
    return f"{value:.1%}" if pct else f"{value:.1f}"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("csv")
    parser.add_argument("--model", default=str(MODEL))
    args = parser.parse_args()

    model = json.loads(Path(args.model).read_text(encoding="utf-8"))
    m = model["metrics"]
    if "test_start_index" not in m:
        raise SystemExit("model.json sans test_start_index : applique le correctif de ml/train.py, puis make train")

    test_ids, fraud_ids, total = load_test_set(args.csv, m["test_start_index"])
    if total != m["rows"] or len(fraud_ids) != m["test_frauds"]:
        raise SystemExit(f"le CSV ne correspond pas au modèle : {total} lignes / {len(fraud_ids)} fraudes de test "
                         f"(modèle : {m['rows']} / {m['test_frauds']})")
    normals = len(test_ids) - len(fraud_ids)

    alerts, _, unique = load_alerts(None)
    by_rule: dict[str, set[str]] = {}
    if not by_rule:
        raise SystemExit("aucune alerte sur la période de test dans data/out : le rejeu n'est pas arrivé jusqu'au "
                         "sink (stack redémarrée pendant le rejeu ? sink arrêté ? data/out vidé ?)")
    for a in alerts:
        if a["transaction_id"] in test_ids:
            by_rule.setdefault(a["rule"], set()).add(a["transaction_id"])

    rules_union = set().union(*(by_rule.get(r, set()) for r in CORE_RULES))
    ml_ids = by_rule.get("ML_SCORE", set())
    rows = [(r, by_rule.get(r, set())) for r in CORE_RULES]
    rows += [("ML_SCORE", ml_ids), ("**Règles seules (union)**", rules_union),
             ("**Règles + ML (union)**", rules_union | ml_ids)]

    lines = [
        "# Évaluation du modèle dans le pipeline (période de test uniquement)", "",
        f"- Période de test : {m['test_period'][0]} → {m['test_period'][1]} | {len(test_ids):,} transactions "
        f"| {len(fraud_ids):,} fraudes ({len(fraud_ids) / len(test_ids):.2%})",
        f"- Alertes uniques lues : {unique:,} | seuil ML : {model['threshold']:.3f}", "",
        "| Détection | Transactions alertées | Fraudes détectées | Précision | Rappel | Fausses alertes / 10 000 tx normales |",
        "|---|---|---|---|---|---|",
    ]
    for label, ids in rows:
        s = score(ids, fraud_ids, normals)
        lines.append(f"| {label} | {s['alerts']:,} | {s['tp']:,} | {fmt(s['precision'], True)} | "
                     f"{fmt(s['recall'], True)} | {fmt(s['fp_per_10k'])} |")

    ml = score(ml_ids, fraud_ids, normals)
    dp = (ml["precision"] or 0) - m["precision_test"]
    dr = (ml["recall"] or 0) - m["recall_test"]
    ok = abs(dp) <= 0.01 and abs(dr) <= 0.01
    lines += [
        "", "**Cohérence entraînement / production (ML_SCORE seul)**",
        f"- Entraînement : précision {m['precision_test']:.3f}, rappel {m['recall_test']:.3f}, PR-AUC {m['pr_auc_test']:.3f}",
        f"- Pipeline      : précision {(ml['precision'] or 0):.3f}, rappel {(ml['recall'] or 0):.3f}",
        f"- Écart         : précision {dp:+.3f}, rappel {dr:+.3f} -> {'COHÉRENT (±0,01)' if ok else 'ÉCART À EXPLIQUER'}",
    ]

    report = "\n".join(lines) + "\n"
    REPORT.write_text(report, encoding="utf-8")
    print(report)
    print(f"rapport écrit : {REPORT}")


if __name__ == "__main__":
    main()