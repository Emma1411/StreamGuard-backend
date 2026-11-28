from __future__ import annotations

import json
import logging
import os
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

log = logging.getLogger(__name__)

DATA_DIR = Path(os.getenv("SG_DATA_DIR", "/opt/airflow/data"))
GT_DIR = Path(os.getenv("SG_GT_DIR", "/opt/airflow/ground_truth"))
JOB = "/opt/airflow/dags/jobs/report_job.py"

# date traitée : celle du run planifié, ou report_date passé en paramètre (déclenchement manuel)
REPORT_DATE = "{{ (dag_run.conf or {}).get('report_date', ds) }}"

MAX_DLQ_RATE = float(os.getenv("MAX_DLQ_RATE", "0.01"))
MAX_LAG = int(os.getenv("MAX_LAG", "50000"))


def notify_failure(context) -> None:
    ti = context["task_instance"]
    msg = f"ÉCHEC {ti.dag_id}.{ti.task_id} run={context['run_id']} tentative={ti.try_number}"
    log.error(msg)
    target = DATA_DIR / "reports" / "failures.log"
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("a", encoding="utf-8") as f:
        f.write(f"{datetime.now(timezone.utc).isoformat()} {msg}\n")


def files_ready(report_date: str) -> bool:
    return any((DATA_DIR / "out" / "alerts" / f"dt={report_date}").glob("hour=*/*.jsonl"))


def _get_json(url: str):
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            return json.loads(resp.read())
    except Exception as exc:  # noqa: BLE001
        log.warning("indisponible : %s (%s)", url, exc)
        return None


def quality_checks(report_date: str) -> None:
    summary = json.loads((DATA_DIR / "reports" / f"dt={report_date}" / "summary.json").read_text())
    problems: list[str] = []

    if summary["alerts_total"] == 0:
        problems.append("aucune alerte sur la journée")
    if summary["silent_rules"]:
        problems.append(f"règles muettes : {summary['silent_rules']}")

    # taux de DLQ = rejets du jour / transactions lues par le validator (via Prometheus)
    prom = os.getenv("PROMETHEUS_URL")
    if prom:
        query = urllib.parse.quote('sum(increase(sg_events_total{component="validator",label="tx"}[24h]))')
        data = _get_json(f"{prom}/api/v1/query?query={query}")
        try:
            total_tx = float(data["data"]["result"][0]["value"][1])
        except (TypeError, KeyError, IndexError, ValueError):
            total_tx = 0.0
        if total_tx > 0:
            rate = summary["dlq_total"] / total_tx
            log.info("taux de DLQ : %.4f", rate)
            if rate > MAX_DLQ_RATE:
                problems.append(f"taux de DLQ {rate:.2%} > {MAX_DLQ_RATE:.2%}")
        else:
            log.warning("taux de DLQ non vérifié (pas de données Prometheus)")

    api = os.getenv("SG_API_URL")
    stats = _get_json(f"{api}/stats") if api else None
    if stats:
        lag = (stats.get("pipeline", {}).get("detector") or {}).get("lag")
        log.info("lag du detector : %s", lag)
        if lag is not None and lag > MAX_LAG:
            problems.append(f"lag du detector {lag} > {MAX_LAG}")
    else:
        log.warning("lag non vérifié (API indisponible)")

    if problems:
        raise RuntimeError("contrôle qualité en échec : " + " ; ".join(problems))
    log.info("contrôle qualité OK")


with DAG(
    dag_id="nightly_report",
    start_date=datetime(2026, 11, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2), "on_failure_callback": notify_failure},
    tags=["streamguard"],
) as dag:
    wait_for_files = PythonSensor(
        task_id="wait_for_files",
        python_callable=files_ready,
        op_kwargs={"report_date": REPORT_DATE},
        poke_interval=60,
        timeout=3600,
        mode="reschedule",
    )

    spark_report = BashOperator(
        task_id="spark_report",
        bash_command=f"python {JOB} --date {REPORT_DATE} --data-dir {DATA_DIR} --ground-truth {GT_DIR}",
    )

    checks = PythonOperator(
        task_id="quality_checks",
        python_callable=quality_checks,
        op_kwargs={"report_date": REPORT_DATE},
    )

    wait_for_files >> spark_report >> checks