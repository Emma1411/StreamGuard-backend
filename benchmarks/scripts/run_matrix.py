import argparse
import json
import os
import platform
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

import psutil
import yaml
from confluent_kafka.admin import AdminClient

from chaos.common import RESULTS_DIR, compose, parse_simulator, pct, read_alerts, run, simulator_cmd
from core.config.settings import ROOT_DIR, get_settings
from core.config.topics import TOPIC_ALERTS, TOPIC_RAW, TOPIC_VALID
from core.repositories.lag import LagProbe, wait_drained
from core.utils.logging import get_logger

log = get_logger("bench")
HERE = Path(__file__).resolve().parent
CPU_GROUPS = {"validator": re.compile(r"validator"), "detector": re.compile(r"detector"),
              "kafka": re.compile(r"sg-kafka-\d+$")}


def machine_info() -> dict:
    return {
        "platform": platform.platform(),
        "processor": platform.processor(),
        "cpu_count_logical": os.cpu_count(),
        "ram_gb": round(psutil.virtual_memory().total / 1e9, 1),
        "python": platform.python_version(),
        "note": "le débit dépend de cette machine ; Kafka, les apps et le simulateur partagent les mêmes cœurs",
    }


class CpuSampler(threading.Thread):
    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.stop_event = threading.Event()
        self.samples: list[tuple[float, str, float]] = []

    def run(self) -> None:
        while not self.stop_event.is_set():
            out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}}"],
                                 capture_output=True, text=True).stdout
            now, totals = time.time(), {g: 0.0 for g in CPU_GROUPS}
            for line in out.splitlines():
                parts = line.split()
                if len(parts) != 2:
                    continue
                for group, rx in CPU_GROUPS.items():
                    if rx.search(parts[0]):
                        try:
                            totals[group] += float(parts[1].rstrip("%"))
                        except ValueError:
                            pass
            self.samples.extend((now, g, v) for g, v in totals.items())
            time.sleep(1)


def reset_topics(partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": get_settings().kafka_bootstrap_servers})
    names = [t for t in admin.list_topics(timeout=10).topics if not t.startswith("_")]  # garde _schemas
    if names:
        for fut in admin.delete_topics(names, operation_timeout=30).values():
            try:
                fut.result()
            except Exception as exc:  # noqa: BLE001
                log.warning("suppression : %s", exc)
    deadline = time.time() + 60
    while time.time() < deadline:
        if not [t for t in admin.list_topics(timeout=10).topics if not t.startswith("_")]:
            break
        time.sleep(1)
    run([sys.executable, "-m", "core.repositories.kafka_admin"], env={"KAFKA_PARTITIONS": str(partitions)})


def window_rate(samples: list[tuple[float, int]], t_from: float, t_to: float) -> float | None:
    inside = [s for s in samples if t_from <= s[0] <= t_to]
    if len(inside) < 2 or inside[-1][0] == inside[0][0]:
        return None
    return (inside[-1][1] - inside[0][1]) / (inside[-1][0] - inside[0][0])


def run_one(cfg: dict, rep: int) -> dict:
    stamp = int(time.time())
    vgroup, dgroup = f"bench-val-{stamp}", f"bench-det-{stamp}"
    log.info("=== %s (répétition %d) : %s", cfg["name"], rep, {k: v for k, v in cfg.items() if k != "name"})

    compose("--profile", "apps", "rm", "-sf", "validator", "detector", check=False)
    reset_topics(cfg["partitions"])
    compose("--profile", "apps", "up", "-d", "--force-recreate", "--no-deps",
            "--scale", f"validator={cfg['validators']}", "--scale", f"detector={cfg['detectors']}",
            "validator", "detector", env={"VALIDATOR_GROUP": vgroup, "DETECTOR_GROUP": dgroup})
    time.sleep(cfg["startup_wait_seconds"])

    vprobe, dprobe = LagProbe(vgroup, TOPIC_RAW), LagProbe(dgroup, TOPIC_VALID)
    rows: list[tuple[float, int, int, int, int]] = []  # ts, lag_v, committed_v, lag_d, committed_d
    stop = threading.Event()

    def sampler() -> None:
        while not stop.is_set():
            try:
                v, d = vprobe.sample(), dprobe.sample()
                rows.append((time.time(), v.lag, v.committed, d.lag, d.committed))
            except Exception as exc:  # noqa: BLE001
                log.warning("relevé : %s", exc)
            time.sleep(1)

    sampler_thread = threading.Thread(target=sampler, daemon=True)
    cpu = CpuSampler()
    sampler_thread.start()
    cpu.start()

    t0 = time.time()
    sim = subprocess.run(
        simulator_cmd(cfg["rate"], cfg["duration_seconds"], accounts=cfg["accounts"],
                      extra=("--linger-ms", str(cfg["linger_ms"]), "--batch-size", str(cfg["batch_size"]))),
        cwd=ROOT_DIR, capture_output=True, text=True)
    w_from, w_to = t0 + cfg["warmup_seconds"], t0 + cfg["duration_seconds"]

    try:
        wait_drained(dprobe, 24, timeout_s=180)
    except TimeoutError:
        log.warning("lag non résorbé 180 s après la fin de la production")
    stop.set()
    cpu.stop_event.set()
    sampler_thread.join()

    inside = [r for r in rows if w_from <= r[0] <= w_to]
    alerts = read_alerts(TOPIC_ALERTS)
    lat = [(a["detected_at"] - a["produced_at"]).total_seconds() * 1000
           for a in alerts if w_from <= a["produced_at"].timestamp() <= w_to]
    ids = [a["alert_id"] for a in alerts]

    cpu_stats = {}
    for group in CPU_GROUPS:
        vals = [v for ts, g, v in cpu.samples if g == group and w_from <= ts <= w_to]
        cpu_stats[group] = {"mean_pct": round(sum(vals) / len(vals), 1), "max_pct": round(max(vals), 1)} if vals else None

    result = {
        "config": cfg, "repetition": rep, "machine": machine_info(),
        "producer": parse_simulator(sim.stdout),
        "validator_msg_s": window_rate([(r[0], r[2]) for r in rows], w_from, w_to),
        "detector_msg_s": window_rate([(r[0], r[4]) for r in rows], w_from, w_to),
        "lag_max_validator": max((r[1] for r in inside), default=None),
        "lag_max_detector": max((r[3] for r in inside), default=None),
        "alert_latency_ms": {"n": len(lat), "p50": pct(lat, 50), "p95": pct(lat, 95), "p99": pct(lat, 99)},
        "alert_duplicates": len(ids) - len(set(ids)),
        "cpu": cpu_stats,
        "caveat": "offsets du detector : incluent les marqueurs de transaction (de l'ordre de 1 % à 1 000 msg/s)",
    }
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / f"bench-{cfg['name']}-r{rep}.json"
    out.write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    log.info("résultat : %s", out)
    return result


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--only", default="", help="noms séparés par des virgules")
    p.add_argument("--reps", type=int, default=0)
    p.add_argument("--duration", type=int, default=0)
    p.add_argument("--warmup", type=int, default=0)
    a = p.parse_args()

    spec = yaml.safe_load((HERE / "matrix.yaml").read_text(encoding="utf-8"))
    wanted = {n for n in a.only.split(",") if n}
    configs = [{**spec["defaults"], **c} for c in spec["configs"] if not wanted or c["name"] in wanted]
    if not configs:
        sys.exit("aucune configuration sélectionnée")

    for cfg in configs:
        if a.duration:
            cfg["duration_seconds"] = a.duration
        if a.warmup:
            cfg["warmup_seconds"] = a.warmup
        for rep in range(1, (a.reps or cfg["repetitions"]) + 1):
            run_one(cfg, rep)

    compose("--profile", "apps", "rm", "-sf", "validator", "detector", check=False)


if __name__ == "__main__":
    main()