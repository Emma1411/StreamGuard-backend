import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

CORE_RULES = ["VELOCITY", "AMOUNT_OUTLIER", "IMPOSSIBLE_TRAVEL", "CARD_TESTING"]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="YYYY-MM-DD (partition UTC du sink)")
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--ground-truth", default="")
    args = parser.parse_args()

    spark = (SparkSession.builder.master("local[2]").appName("sg-nightly-report")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.driver.memory", "1g")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    base = Path(args.data_dir)
    out = base / "reports" / f"dt={args.date}"
    out.mkdir(parents=True, exist_ok=True)

    # le sink est at-least-once : on déduplique par alert_id
    alerts = spark.read.json(str(base / "out" / "alerts" / f"dt={args.date}" / "hour=*" / "*.jsonl")) \
        .dropDuplicates(["alert_id"])
    alerts = alerts.withColumn(
        "latency_ms",
        (F.col("detected_at").cast("timestamp").cast("double")
         - F.col("produced_at").cast("timestamp").cast("double")) * 1000,
    ).cache()
    total = alerts.count()

    by_rule = alerts.groupBy("rule").agg(
        F.count("*").alias("alerts"),
        F.countDistinct("account_id").alias("accounts"),
        F.round(F.avg("score"), 3).alias("avg_score"),
        F.expr("percentile_approx(latency_ms, 0.5)").alias("latency_p50_ms"),
        F.expr("percentile_approx(latency_ms, 0.99)").alias("latency_p99_ms"),
    )
    top_accounts = (alerts.groupBy("account_id")
                    .agg(F.count("*").alias("alerts"), F.collect_set("rule").alias("rules"))
                    .orderBy(F.desc("alerts")).limit(20))

    by_rule.coalesce(1).write.mode("overwrite").parquet(str(out / "by_rule"))
    top_accounts.coalesce(1).write.mode("overwrite").parquet(str(out / "top_accounts"))

    rule_counts = {r["rule"]: r["alerts"] for r in by_rule.collect()}
    latency = alerts.selectExpr("percentile_approx(latency_ms, array(0.5, 0.95, 0.99)) AS p").first()["p"]

    # DLQ
    dlq_by_reason: dict[str, int] = {}
    try:
        dlq = spark.read.json(str(base / "out" / "dlq" / f"dt={args.date}" / "hour=*" / "*.jsonl"))
        dlq_by_reason = {r["reason"]: r["n"] for r in dlq.groupBy("reason").agg(F.count("*").alias("n")).collect()}
    except AnalysisException:
        pass

    # faux positifs estimés : seulement si la vérité terrain du simulateur est disponible
    fp_estimate = None
    gt_dir = Path(args.ground_truth) if args.ground_truth else None
    if gt_dir and total and any(gt_dir.glob("run-*.jsonl")):
        gt = (spark.read.json(str(gt_dir / "run-*.jsonl")).filter("is_trigger = true")
              .select("transaction_id", F.col("rule").alias("gt_rule")).dropDuplicates())
        tp = alerts.join(gt, "transaction_id").filter(F.col("rule") == F.col("gt_rule")).count()
        fp_estimate = round(1 - tp / total, 4)

    summary = {
        "date": args.date,
        "alerts_total": total,
        "alerts_by_rule": rule_counts,
        "silent_rules": [r for r in CORE_RULES if rule_counts.get(r, 0) == 0],
        "dlq_total": sum(dlq_by_reason.values()),
        "dlq_by_reason": dlq_by_reason,
        "latency_ms": {"p50": latency[0], "p95": latency[1], "p99": latency[2]} if latency else None,
        "false_positive_rate_estimate": fp_estimate,
        "fp_note": "estimation sur la vérité terrain du simulateur (absente = null)",
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()