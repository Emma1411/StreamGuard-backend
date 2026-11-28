import argparse
import json
import random
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

from core.config.topics import TOPIC_RAW
from core.repositories.producer import AvroProducer
from core.utils.logging import get_logger
from simulator.generate import World
from simulator.producer_config import producer_overrides
from simulator.scenarios import card_testing, outlier, travel, velocity

log = get_logger("simulator")

SCENARIOS = {
    "velocity": velocity,
    "travel": travel,
    "card_testing": card_testing,
    "outlier": outlier,
}
GT_DIR = Path(__file__).resolve().parent / "ground_truth"


def parse_scenarios(value: str) -> list[str]:
    if value == "none":
        return []
    if value == "all":
        return list(SCENARIOS)
    names = [v.strip() for v in value.split(",") if v.strip()]
    unknown = [n for n in names if n not in SCENARIOS]
    if unknown:
        raise SystemExit(f"scénarios inconnus : {unknown} (valides : {', '.join(SCENARIOS)})")
    return names


def run(args: argparse.Namespace) -> None:
    names = parse_scenarios(args.scenarios)
    n_accounts = args.accounts or min(max(1000, int(args.rate * 200)), 1_000_000)

    log.info("génération du monde : %d comptes ...", n_accounts)
    world = World(n_accounts, seed=args.seed)
    rng = random.Random(args.seed + 1)

    producer = AvroProducer(
        "transaction",
        producer_overrides(args.linger_ms, args.batch_size, args.compression),
    )

    GT_DIR.mkdir(parents=True, exist_ok=True)
    gt_path = GT_DIR / f"run-{datetime.now():%Y%m%d-%H%M%S}.jsonl"

    mean_len = sum(SCENARIOS[n].EXPECTED_LEN for n in names) / len(names) if names else 1.0
    instances_per_sec = args.rate * args.fraud_ratio / mean_len if names else 0.0

    log.info(
        "cible=%d msg/s durée=%ds comptes=%d (~%.1f tx/min/compte) scénarios=%s fraudes≈%.2f%%",
        args.rate, args.duration, n_accounts, args.rate * 60 / n_accounts,
        names or "aucun", args.fraud_ratio * 100,
    )

    sent = 0
    fraud_tx = 0
    instances: Counter = Counter()
    credit = 0.0
    start = last = last_report = time.perf_counter()
    sent_at_report = 0

    try:
        with gt_path.open("w", encoding="utf-8") as gt:
            while True:
                now = time.perf_counter()
                elapsed = now - start
                if elapsed >= args.duration:
                    break

                # --- fraudes ---
                credit += instances_per_sec * (now - last)
                last = now
                while credit >= 1.0:
                    credit -= 1.0
                    name = rng.choice(names)
                    inst = SCENARIOS[name].build(world, int(time.time() * 1000))
                    for item in inst.items:
                        tx = item.tx
                        producer.produce(args.topic, tx["account_id"], tx)
                        gt.write(
                            json.dumps(
                                {
                                    "transaction_id": tx["transaction_id"],
                                    "account_id": tx["account_id"],
                                    "rule": inst.rule,
                                    "scenario_id": inst.scenario_id,
                                    "is_trigger": item.is_trigger,
                                }
                            )
                            + "\n"
                        )
                    sent += len(inst.items)
                    fraud_tx += len(inst.items)
                    instances[name] += 1

                # --- trafic normal ---
                n = min(int(elapsed * args.rate) - sent, int(args.rate * 0.25) + 1)
                if n <= 0:
                    time.sleep(0.001)
                else:
                    for _ in range(n):
                        tx = world.normal_transaction()
                        producer.produce(args.topic, tx["account_id"], tx)
                    sent += n

                # --- rapport chaque seconde ---
                if now - last_report >= 1.0:
                    rate = (sent - sent_at_report) / (now - last_report)
                    log.info("t=%3ds envoyés=%d débit=%.0f msg/s", int(elapsed), sent, rate)
                    last_report = now
                    sent_at_report = sent
    except KeyboardInterrupt:
        log.warning("interrompu, vidage du buffer ...")
    finally:
        not_delivered = producer.flush()

    total = time.perf_counter() - start
    log.info("terminé : %d msg en %.1fs -> %.0f msg/s moyen", sent, total, sent / total)
    log.info("fraudes : %d tx, instances=%s", fraud_tx, dict(instances))
    log.info("messages non livrés : %d", not_delivered)
    log.info("vérité terrain : %s", gt_path)
    gt_path.with_suffix(".meta.json").write_text(json.dumps({
        "rate": args.rate, "duration_s": args.duration, "accounts": n_accounts,
        "fraud_ratio": args.fraud_ratio, "scenarios": names, "seed": args.seed,
        "sent": sent, "fraud_tx": fraud_tx, "seconds": round(total, 1),
    }, indent=2), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(prog="simulator")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("run", help="génère du trafic vers Kafka")
    p.add_argument("--rate", type=int, default=1000, help="msg/s cible (total, fraudes incluses)")
    p.add_argument("--duration", type=int, default=60, help="secondes")
    p.add_argument("--scenarios", default="all", help="all | none | velocity,travel,card_testing,outlier")
    p.add_argument("--fraud-ratio", type=float, default=0.005, help="part des transactions frauduleuses")
    p.add_argument("--accounts", type=int, default=0, help="0 = auto (rate x 40)")
    p.add_argument("--topic", default=TOPIC_RAW)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--linger-ms", type=int, default=None)
    p.add_argument("--batch-size", type=int, default=None)
    p.add_argument("--compression", default=None)
    p.set_defaults(func=run)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()