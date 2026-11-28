import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from confluent_kafka import KafkaError


from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from core.config.settings import ROOT_DIR, get_settings
from core.config.topics import TOPIC_DLQ, TOPIC_VALID
from core.repositories.consumer import AvroDecoder, build_consumer
from core.utils.logging import get_logger

log = get_logger("ops")
RESULTS_DIR = ROOT_DIR / "benchmarks" / "results"

SIM_RE = re.compile(r"terminé : (\d+) msg en ([\d.]+)s -> (\d+) msg/s")
UNDELIVERED_RE = re.compile(r"non livrés : (\d+)")


def run(cmd: list[str], check: bool = True, capture: bool = False, env: dict | None = None):
    log.info("$ %s", " ".join(cmd))
    return subprocess.run(cmd, cwd=ROOT_DIR, check=check, text=True, capture_output=capture,
                          env={**os.environ, **(env or {})})


def compose(*args: str, **kw):
    return run(["docker", "compose", *args], **kw)


def docker(*args: str, **kw):
    return run(["docker", *args], **kw)


def admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": get_settings().kafka_bootstrap_servers})


def create_topics(specs: dict[str, int]) -> None:
    s = get_settings()

    new = [
        NewTopic(
            name,
            num_partitions=partitions,
            replication_factor=s.kafka_replication_factor,
            config={
                "min.insync.replicas": str(s.kafka_min_insync_replicas)
            },
        )
        for name, partitions in specs.items()
    ]

    # IMPORTANT : conserver le client vivant pendant toutes les opérations.
    client = admin()

    futures = client.create_topics(
        new,
        request_timeout=30,
    )

    for topic, future in futures.items():
        try:
            future.result(timeout=35)
            log.info("Topic créé : %s", topic)

        except Exception as exc:
            error = exc.args[0] if exc.args else None

            if (
                isinstance(error, KafkaError)
                and error.code() == KafkaError.TOPIC_ALREADY_EXISTS
            ):
                log.info("Topic déjà existant : %s", topic)
                continue

            log.exception("Échec de création du topic %s", topic)
            raise

def topic_size(topic: str) -> int:
    c = Consumer({"bootstrap.servers": get_settings().kafka_bootstrap_servers, "group.id": "sg-size-probe"})
    try:
        meta = c.list_topics(topic, timeout=10).topics[topic]
        total = 0
        for p in meta.partitions:
            low, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            total += max(high - low, 0)
        return total
    finally:
        c.close()


def leaders(topic: str) -> dict[int, tuple[int, list[int], list[int]]]:
    meta = admin().list_topics(topic, timeout=5).topics[topic]
    return {pid: (pm.leader, list(pm.replicas), list(pm.isrs)) for pid, pm in meta.partitions.items()}


def simulator_cmd(rate: int, duration: int, scenarios: str = "all", fraud_ratio: float = 0.005,
                  accounts: int = 0, extra: tuple[str, ...] = ()) -> list[str]:
    cmd = [sys.executable, "-m", "simulator", "run", "--rate", str(rate), "--duration", str(duration),
           "--scenarios", scenarios, "--fraud-ratio", str(fraud_ratio)]
    if accounts:
        cmd += ["--accounts", str(accounts)]
    return cmd + list(extra)


def parse_simulator(output: str) -> dict:
    m = SIM_RE.search(output)
    u = UNDELIVERED_RE.search(output)
    return {
        "sent": int(m.group(1)) if m else 0,
        "seconds": float(m.group(2)) if m else 0.0,
        "producer_msg_s": int(m.group(3)) if m else 0,
        "undelivered": int(u.group(1)) if u else -1,
    }


def run_simulator(rate: int, duration: int, **kw) -> dict:
    proc = run(simulator_cmd(rate, duration, **kw), capture=True)
    print(proc.stdout[-1500:])
    return parse_simulator(proc.stdout)


def read_alerts(topic: str, idle_s: float = 5.0, timeout_s: float = 600) -> list[dict]:
    group = f"read-alerts-{time.time_ns()}"
    consumer = build_consumer(group, [topic])
    decoder = AvroDecoder("alert")
    alerts: list[dict] = []
    last, deadline = time.time(), time.time() + timeout_s
    try:
        while time.time() < deadline:
            got = [m for m in consumer.consume(num_messages=2000, timeout=1.0) if not m.error()]
            if got:
                last = time.time()
                alerts.extend(decoder.decode(m) for m in got)
            elif time.time() - last > (idle_s if alerts else idle_s * 3):
                break
    finally:
        consumer.close()
    return alerts


def count_messages(topic: str, read_committed: bool = True, idle_s: float = 5.0, timeout_s: float = 900) -> int:
    consumer = build_consumer(f"count-{time.time_ns()}", [topic], read_committed=read_committed)
    n, last, deadline = 0, time.time(), time.time() + timeout_s
    try:
        while time.time() < deadline:
            got = [m for m in consumer.consume(num_messages=5000, timeout=1.0) if not m.error()]
            if got:
                n += len(got)
                last = time.time()
            elif time.time() - last > (idle_s if n else idle_s * 3):
                break
    finally:
        consumer.close()
    return n


def collect_by_key(key: bytes, want_valid: int, want_dlq: int, timeout_s: float = 120, grace_s: float = 3):
    """Messages d'une clé dans transactions.valid (ids) et transactions.dlq (raison, payload, en-têtes)."""
    run_id = time.time_ns()
    valid_c = build_consumer(f"collect-valid-{run_id}", [TOPIC_VALID])
    dlq_c = build_consumer(f"collect-dlq-{run_id}", [TOPIC_DLQ])
    decoder = AvroDecoder("transaction")
    valid_ids: list[str] = []
    dlq: list[dict] = []
    deadline = time.time() + timeout_s
    try:
        while time.time() < deadline:
            for m in valid_c.consume(num_messages=2000, timeout=0.3):
                if not m.error() and m.key() == key:
                    valid_ids.append(decoder.decode(m)["transaction_id"])
            for m in dlq_c.consume(num_messages=200, timeout=0.3):
                if not m.error() and m.key() == key:
                    headers = dict(m.headers() or [])
                    dlq.append({"reason": headers["reason"].decode(), "value": m.value(), "headers": headers})
            if len(valid_ids) >= want_valid and len(dlq) >= want_dlq:
                deadline = min(deadline, time.time() + grace_s)
    finally:
        valid_c.close()
        dlq_c.close()
    return valid_ids, dlq


def start_detector(name: str, group: str, alerts_topic: str, profile_topic: str,
                   rules_file: str | None = None) -> str:
    env = ["-e", f"DETECTOR_GROUP={group}", "-e", f"DETECTOR_ALERTS_TOPIC={alerts_topic}",
           "-e", f"DETECTOR_PROFILE_TOPIC={profile_topic}", "-e", f"INSTANCE_ID={name}"]
    if rules_file:
        env += ["-e", f"RULES_FILE={rules_file}"]
    compose("--profile", "apps", "run", "-d", "--no-deps", "--name", name, *env, "detector")
    return name


def remove_container(name: str, kill: bool = False) -> None:
    if kill:
        docker("kill", name, check=False)
    docker("rm", "-f", name, check=False)


def pct(values: list[float], p: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, round(p / 100 * (len(ordered) - 1)))]


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def write_report(name: str, data: dict) -> Path:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    path = RESULTS_DIR / f"chaos-{name}-{datetime.now():%Y%m%d-%H%M%S}.json"
    path.write_text(json.dumps({"test": name, "at": now_iso(), **data}, indent=2, default=str), encoding="utf-8")
    log.info("rapport : %s", path)
    return path