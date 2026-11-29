import json
import statistics
from collections import defaultdict

from chaos.common import RESULTS_DIR

COLUMNS = [
    ("partitions", lambda r: r["config"]["partitions"]),
    ("validators", lambda r: r["config"]["validators"]),
    ("detectors", lambda r: r["config"]["detectors"]),
    ("cible msg/s", lambda r: r["config"]["rate"]),
    ("producteur msg/s", lambda r: r["producer"]["producer_msg_s"]),
    ("validator msg/s", lambda r: r["validator_msg_s"]),
    ("detector msg/s", lambda r: r["detector_msg_s"]),
    ("alertes (n)", lambda r: r["alert_latency_ms"]["n"]),
    ("p50 ms", lambda r: r["alert_latency_ms"]["p50"]),
    ("p95 ms", lambda r: r["alert_latency_ms"]["p95"]),
    ("p99 ms", lambda r: r["alert_latency_ms"]["p99"]),
    ("lag max detector", lambda r: r["lag_max_detector"]),
    ("CPU detector %", lambda r: (r["cpu"].get("detector") or {}).get("mean_pct")),
]


def median(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def fmt(v):
    return "n/a" if v is None else f"{v:,.0f}"


def main() -> None:
    runs = defaultdict(list)
    for file in sorted(RESULTS_DIR.glob("bench-*-r*.json")):
        data = json.loads(file.read_text(encoding="utf-8"))
        runs[data["config"]["name"]].append(data)
    if not runs:
        raise SystemExit("aucun résultat dans benchmarks/results/")

    machine = next(iter(runs.values()))[0]["machine"]
    lines = [
        "# Résultats des benchmarks", "",
        f"Machine : {machine['processor']} | {machine['cpu_count_logical']} cœurs logiques | {machine['ram_gb']} Go | {machine['platform']}",
        "Valeurs : médiane sur les répétitions. Le débit dépend de cette machine.", "",
        "| Config | Rép. | " + " | ".join(c[0] for c in COLUMNS) + " |",
        "|---|---|" + "---|" * len(COLUMNS),
    ]
    summary = {}
    for name, items in runs.items():
        row = {label: median([fn(r) for r in items]) for label, fn in COLUMNS}
        summary[name] = {"repetitions": len(items), "config": items[0]["config"], **row}
        lines.append(f"| {name} | {len(items)} | " + " | ".join(fmt(row[c[0]]) for c in COLUMNS) + " |")

    (RESULTS_DIR / "SUMMARY.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (RESULTS_DIR / "summary.json").write_text(json.dumps({"machine": machine, "configs": summary}, indent=2), encoding="utf-8")
    print("\n".join(lines))


if __name__ == "__main__":
    main()