import argparse
import subprocess
import sys
import time

from chaos.common import (ROOT_DIR, admin, compose, count_messages, docker, leaders, parse_simulator, pct,
                          read_alerts, simulator_cmd, topic_size, write_report)
from core.config.topics import GROUP_DETECTOR, GROUP_VALIDATOR, TOPIC_ALERTS, TOPIC_DLQ, TOPIC_RAW, TOPIC_VALID
from core.repositories.lag import LagProbe, wait_drained
from core.utils.logging import get_logger

log = get_logger("chaos.kill_broker")
VICTIM_CONTAINER, VICTIM_ID = "sg-kafka-2", 2


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--rate", type=int, default=2000)
    p.add_argument("--duration", type=int, default=90)
    p.add_argument("--kill-after", type=int, default=20)
    p.add_argument("--tolerance", type=int, default=24)
    a = p.parse_args()

    if len(admin().list_topics(timeout=10).brokers) < 3:
        sys.exit("profil full requis : make reset-full && make up-full")
    if topic_size(TOPIC_RAW) != 0:
        sys.exit("transactions.raw n'est pas vide : make reset-full && make up-full avant ce test")

    compose("--profile", "apps", "up", "-d", "validator", "detector")
    time.sleep(20)
    vprobe, dprobe = LagProbe(GROUP_VALIDATOR, TOPIC_RAW), LagProbe(GROUP_DETECTOR, TOPIC_VALID)

    sim = subprocess.Popen(simulator_cmd(a.rate, a.duration, accounts=100_000), cwd=ROOT_DIR,
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    t0, t_kill, leader_recovery, max_lag, sample_errors = time.time(), None, None, 0, 0

    while sim.poll() is None:
        now = time.time()
        if t_kill is None and now - t0 >= a.kill_after:
            docker("kill", VICTIM_CONTAINER)
            t_kill = now
        try:
            max_lag = max(max_lag, vprobe.sample().lag, dprobe.sample().lag) if t_kill else max_lag
            if t_kill and leader_recovery is None:
                if all(ld not in (-1, VICTIM_ID) for ld, _, _ in leaders(TOPIC_RAW).values()):
                    leader_recovery = now - t_kill
        except Exception as exc:  # noqa: BLE001 - normal pendant l'élection
            sample_errors += 1
            log.warning("relevé impossible : %s", exc)
        time.sleep(1)

    sim_out = sim.communicate()[0]
    sent = parse_simulator(sim_out)
    wait_drained(vprobe, a.tolerance)
    wait_drained(dprobe, a.tolerance)

    docker("start", VICTIM_CONTAINER)
    t_restart, isr_recovery = time.time(), None
    while time.time() - t_restart < 180:
        try:
            if all(set(isr) == set(rep) for _, rep, isr in leaders(TOPIC_RAW).values()):
                isr_recovery = time.time() - t_restart
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(2)
    time.sleep(3)

    raw_n, valid_n, dlq_n = topic_size(TOPIC_RAW), count_messages(TOPIC_VALID), count_messages(TOPIC_DLQ)

    buckets: dict[str, list[float]] = {"avant": [], "30s_apres_kill": [], "ensuite": []}
    for al in read_alerts(TOPIC_ALERTS):
        t = al["produced_at"].timestamp()
        lat = (al["detected_at"] - al["produced_at"]).total_seconds() * 1000
        key = "avant" if t < t_kill else "30s_apres_kill" if t < t_kill + 30 else "ensuite"
        buckets[key].append(lat)

    result = {
        "sent": sent, "raw_total": raw_n, "valid": valid_n, "dlq": dlq_n,
        "lost": sent["sent"] - (valid_n + dlq_n),
        "leader_election_seconds": round(leader_recovery, 1) if leader_recovery is not None else None,
        "isr_recovery_seconds": round(isr_recovery, 1) if isr_recovery is not None else None,
        "max_lag_after_kill": max_lag, "sample_errors": sample_errors,
        "alert_latency_ms": {k: {"n": len(v), "p50": pct(v, 50), "p99": pct(v, 99)} for k, v in buckets.items()},
    }
    ok = (sent["undelivered"] == 0 and sent["sent"] == raw_n == valid_n + dlq_n)
    result["passed"] = ok
    write_report("kill-broker", result)
    for k, v in result.items():
        print(f"{k:28} {v}")
    print("RÉSULTAT :", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()