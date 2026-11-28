import argparse
import json
import time
from decimal import Decimal

import yaml
from sklearn.metrics import average_precision_score

from core.config.settings import ROOT_DIR
from core.utils.sparkov import SparkovReader
from detector.models.account_state import AccountState
from detector.models.tx_view import TxView
from detector.services.detection_service import DetectionService
from eval.evaluate_ml import CORE_RULES, MODEL, fmt, score

REPORT = ROOT_DIR / "eval" / "report_ml_memory.md"
RULES_FILE = ROOT_DIR / "detector" / "config" / "rules.ml.yaml"


def main() -> None:
    parser = argparse.ArgumentParser(description="Rejeu en mémoire (sans Kafka) du code de détection, ML inclus")
    parser.add_argument("csv")
    args = parser.parse_args()

    model = json.loads(MODEL.read_text(encoding="utf-8"))
    m = model["metrics"]
    if "test_start_index" not in m:
        raise SystemExit("model.json sans test_start_index : applique le correctif de ml/train.py, puis make train")

    cfg = yaml.safe_load(RULES_FILE.read_text(encoding="utf-8"))
    service = DetectionService(cfg, cfg["runtime"]["grace_seconds"])
    ml_rule = next((r for r in service.rules if r.name.value == "ML_SCORE"), None)
    if ml_rule is None:
        raise SystemExit("règle ML_SCORE non chargée : vérifie ml/artifacts/model.json et rules.ml.yaml")

    start = m["test_start_index"]
    states: dict[str, AccountState] = {}
    flagged: dict[str, set[str]] = {}
    fraud_ids: set[str] = set()
    scores: list[float] = []
    labels: list[int] = []
    normals = late = total = 0
    t0 = time.time()

    for index, row in enumerate(SparkovReader(args.csv).rows()):
        total = index + 1
        tx = TxView(
            transaction_id=row.transaction_id,
            account_id=row.account_raw,
            amount=float(Decimal(f"{row.amount:.2f}")),   # même arrondi que le rejeu Kafka
            merchant_category=row.category,
            home_lat=row.home_lat, home_lon=row.home_lon,
            merchant_lat=row.merchant_lat, merchant_lon=row.merchant_lon,
            event_ms=row.event_ms, produced_ms=row.event_ms,
        )
        state = states.setdefault(row.account_raw, AccountState())
        in_test = index >= start
        p = ml_rule.scorer.score(tx, state.raw_stats) if in_test else None  # profil avant la transaction

        outcome = service.process(tx, state)
        if outcome.late:
            late += 1
            continue
        if in_test:
            scores.append(p)
            labels.append(int(row.is_fraud))
            if row.is_fraud:
                fraud_ids.add(row.transaction_id)
            else:
                normals += 1
            for detection in outcome.detections:
                flagged.setdefault(detection.rule.value, set()).add(row.transaction_id)
        if total % 200_000 == 0:
            print(f"  {total:,} lignes ({time.time() - t0:.0f} s)")

    if total != m["rows"] or len(fraud_ids) != m["test_frauds"]:
        raise SystemExit(f"le CSV ne correspond pas au modèle : {total} lignes / {len(fraud_ids)} fraudes de test "
                         f"(modèle : {m['rows']} / {m['test_frauds']})")

    pr_auc = average_precision_score(labels, scores)
    rules_union = set().union(*(flagged.get(r, set()) for r in CORE_RULES))
    ml_ids = flagged.get("ML_SCORE", set())
    rows = [(r, flagged.get(r, set())) for r in CORE_RULES]
    rows += [("ML_SCORE", ml_ids), ("**Règles seules (union)**", rules_union),
             ("**Règles + ML (union)**", rules_union | ml_ids)]

    ml = score(ml_ids, fraud_ids, normals)
    dp = (ml["precision"] or 0) - m["precision_test"]
    dr = (ml["recall"] or 0) - m["recall_test"]
    dauc = pr_auc - m["pr_auc_test"]
    ok = abs(dp) <= 0.01 and abs(dr) <= 0.01 and abs(dauc) <= 0.01

    lines = [
        "# Évaluation en mémoire (même code que le detector, sans Kafka)", "",
        f"- Période de test : {m['test_period'][0]} → {m['test_period'][1]} | {len(labels):,} transactions "
        f"| {len(fraud_ids):,} fraudes | événements en retard ignorés (toute la run) : {late}", "",
        "| Détection | Transactions alertées | Fraudes détectées | Précision | Rappel | Fausses alertes / 10 000 tx normales |",
        "|---|---|---|---|---|---|",
    ]
    for label, ids in rows:
        s = score(ids, fraud_ids, normals)
        lines.append(f"| {label} | {s['alerts']:,} | {s['tp']:,} | {fmt(s['precision'], True)} | "
                     f"{fmt(s['recall'], True)} | {fmt(s['fp_per_10k'])} |")
    lines += [
        "", "**Cohérence avec l'entraînement (ML_SCORE seul)**",
        f"- Entraînement : PR-AUC {m['pr_auc_test']:.4f} | précision {m['precision_test']:.3f} | rappel {m['recall_test']:.3f}",
        f"- En mémoire   : PR-AUC {pr_auc:.4f} | précision {(ml['precision'] or 0):.3f} | rappel {(ml['recall'] or 0):.3f}",
        f"- Écart        : PR-AUC {dauc:+.4f} | précision {dp:+.3f} | rappel {dr:+.3f} -> "
        f"{'COHÉRENT (±0,01)' if ok else 'ÉCART À EXPLIQUER'}",
    ]
    report = "\n".join(lines) + "\n"
    REPORT.write_text(report, encoding="utf-8")
    print(report)
    print(f"rapport écrit : {REPORT} ({time.time() - t0:.0f} s)")


if __name__ == "__main__":
    main()