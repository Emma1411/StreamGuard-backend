import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_recall_curve, precision_score, recall_score
from sklearn.preprocessing import StandardScaler

from core.utils.features import SPARKOV_CATEGORIES, compute_features, feature_names
from core.utils.logging import get_logger
from core.utils.sparkov import DEFAULT_COLUMNS, SparkovReader
from core.utils.stats import Welford

log = get_logger("train")
ARTIFACTS = Path(__file__).resolve().parent / "artifacts"


def build_dataset(reader: SparkovReader, categories: list[str], limit: int):
    stats: dict[str, Welford] = {}
    chunks, buf, labels, times = [], [], [], []
    last_ts = 0

    for row in reader.rows(limit=limit):
        if row.event_ms < last_ts:
            raise SystemExit("CSV non trié par date : trie-le d'abord (la séparation train/test est temporelle).")
        last_ts = row.event_ms

        w = stats.setdefault(row.account_raw, Welford())
        buf.append(compute_features(
            row.amount, w.n, w.mean, w.std, row.event_ms,
            row.home_lat, row.home_lon, row.merchant_lat, row.merchant_lon,
            row.category, categories,
        ))
        w.update(row.amount)  # le profil ne voit jamais la transaction courante
        labels.append(row.is_fraud)
        times.append(row.event_ms)

        if len(buf) >= 100_000:
            chunks.append(np.asarray(buf, dtype=np.float32))
            buf = []
    if buf:
        chunks.append(np.asarray(buf, dtype=np.float32))

    return np.vstack(chunks), np.asarray(labels, dtype=np.int8), np.asarray(times, dtype=np.int64)


def fmt(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("csv")
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--col", action="append", default=[])
    args = parser.parse_args()

    overrides = {}
    for item in args.col:
        key, _, value = item.partition("=")
        if key not in DEFAULT_COLUMNS:
            raise SystemExit(f"--col invalide : {item}")
        overrides[key] = value

    categories = SPARKOV_CATEGORIES
    log.info("calcul des features ...")
    X, y, t = build_dataset(SparkovReader(args.csv, overrides), categories, args.limit)
    n = len(y)
    log.info("%d lignes | %d fraudes (%.3f%%)", n, int(y.sum()), y.mean() * 100)

    # séparation temporelle 70 / 10 / 20, jamais aléatoire
    i_train, i_val = int(0.7 * n), int(0.8 * n)
    X_tr, y_tr = X[:i_train], y[:i_train]
    X_va, y_va = X[i_train:i_val], y[i_train:i_val]
    X_te, y_te = X[i_val:], y[i_val:]
    log.info("train %s → %s | val %s → %s | test %s → %s",
             fmt(t[0]), fmt(t[i_train - 1]), fmt(t[i_train]), fmt(t[i_val - 1]), fmt(t[i_val]), fmt(t[-1]))
    for name, labels in (("train", y_tr), ("val", y_va), ("test", y_te)):
        if labels.sum() == 0:
            raise SystemExit(f"aucune fraude dans {name} : augmente --limit")

    scaler = StandardScaler().fit(X_tr)
    clf = LogisticRegression(class_weight="balanced", max_iter=1000)
    clf.fit(scaler.transform(X_tr), y_tr)

    # seuil choisi sur la validation (F1 max), puis mesuré sur le test
    s_va = clf.predict_proba(scaler.transform(X_va))[:, 1]
    p, r, th = precision_recall_curve(y_va, s_va)
    f1 = 2 * p[:-1] * r[:-1] / np.maximum(p[:-1] + r[:-1], 1e-9)
    threshold = float(th[int(f1.argmax())])

    s_te = clf.predict_proba(scaler.transform(X_te))[:, 1]
    pred = (s_te >= threshold).astype(int)
    metrics = {
        "rows": n,
        "test_start_index": i_val,
        "test_rows": int(n - i_val),
        "test_frauds": int(y_te.sum()),
        "fraud_rate_test": float(y_te.mean()),
        "pr_auc_test": float(average_precision_score(y_te, s_te)),
        "threshold": threshold,
        "precision_test": float(precision_score(y_te, pred, zero_division=0)),
        "recall_test": float(recall_score(y_te, pred, zero_division=0)),
        "train_period": [fmt(t[0]), fmt(t[i_train - 1])],
        "test_period": [fmt(t[i_val]), fmt(t[-1])],
    }

    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    model = {
        "type": "logistic_regression",
        "features": feature_names(categories),
        "categories": categories,
        "coef": clf.coef_[0].tolist(),
        "intercept": float(clf.intercept_[0]),
        "scaler_mean": scaler.mean_.tolist(),
        "scaler_scale": scaler.scale_.tolist(),
        "threshold": threshold,
        "metrics": metrics,
    }
    (ARTIFACTS / "model.json").write_text(json.dumps(model, indent=2), encoding="utf-8")
    (ARTIFACTS / "metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    joblib.dump({"scaler": scaler, "model": clf, "categories": categories}, ARTIFACTS / "model.joblib")

    log.info("PR-AUC test = %.4f (taux de base %.4f)", metrics["pr_auc_test"], metrics["fraud_rate_test"])
    log.info("à seuil %.3f : précision=%.3f rappel=%.3f",
             threshold, metrics["precision_test"], metrics["recall_test"])
    log.info("modèle écrit dans %s", ARTIFACTS)


if __name__ == "__main__":
    main()