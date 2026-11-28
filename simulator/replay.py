
import argparse
import hashlib
import json
import time
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from core.config.topics import TOPIC_RAW
from core.repositories.producer import AvroProducer
from core.utils.hashing import hash_account_id
from core.utils.logging import get_logger
from core.utils.sparkov import DEFAULT_COLUMNS, SparkovReader
from core.utils.time import from_ms, now_ms
from simulator.producer_config import producer_overrides

log = get_logger("replay")
GT_DIR = Path(__file__).resolve().parent / "ground_truth"


def merchant_id(name: str) -> str:
    return "m-" + hashlib.sha1(name.encode("utf-8")).hexdigest()[:10]


def parse_cols(items: list[str]) -> dict[str, str]:
    out = {}

    for item in items:
        key, _, value = item.partition("=")

        if key not in DEFAULT_COLUMNS or not value:
            raise SystemExit(
                f"--col invalide : {item} "
                f"(clés : {', '.join(DEFAULT_COLUMNS)})"
            )

        out[key] = value

    return out


def main() -> None:
    parser = argparse.ArgumentParser(prog="replay")

    parser.add_argument(
        "csv",
        help="chemin du fichier Sparkov (fraudTrain.csv)"
    )

    parser.add_argument(
        "--speed",
        default="max",
        help="1 = temps réel du jeu, 60 = 60x, max = sans pause"
    )

    parser.add_argument(
        "--rate",
        type=int,
        default=0,
        help="plafond msg/s quand --speed max (0 = illimité)"
    )

    parser.add_argument("--skip", type=int, default=0)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--topic", default=TOPIC_RAW)

    parser.add_argument(
        "--col",
        action="append",
        default=[],
        help="clé=nom_de_colonne (surcharge)"
    )

    parser.add_argument("--linger-ms", type=int, default=None)
    parser.add_argument("--batch-size", type=int, default=None)

    args = parser.parse_args()

    speed = None if args.speed == "max" else float(args.speed)

    if speed is not None and speed <= 0:
        raise SystemExit("--speed doit être supérieur à 0")

    if args.rate < 0:
        raise SystemExit("--rate ne peut pas être négatif")

    reader = SparkovReader(args.csv, parse_cols(args.col))

    producer = AvroProducer(
        "transaction",
        producer_overrides(args.linger_ms, args.batch_size)
    )

    GT_DIR.mkdir(parents=True, exist_ok=True)

    stamp = f"{datetime.now():%Y%m%d-%H%M%S}"

    gt_path = GT_DIR / f"replay-{stamp}.jsonl"
    meta_path = GT_DIR / f"replay-{stamp}.meta.json"

    sent = 0
    frauds = 0
    first_event_ms = None

    start = time.perf_counter()
    last_report = start
    sent_at_report = 0

    interrupted = False

    try:
        with gt_path.open("w", encoding="utf-8") as gt:

            for row in reader.rows(
                skip=args.skip,
                limit=args.limit
            ):

                if first_event_ms is None:
                    first_event_ms = row.event_ms

                now = time.perf_counter()

                # Gestion de la vitesse du replay
                if speed is not None:

                    target = (
                        (row.event_ms - first_event_ms)
                        / 1000
                        / speed
                    )

                    elapsed = now - start

                    if target > elapsed:
                        time.sleep(target - elapsed)

                elif args.rate:

                    elapsed = max(now - start, 1e-6)

                    if sent / elapsed > args.rate:
                        time.sleep(0.0005)

                account_id = hash_account_id(row.account_raw)

                # Construction de la transaction Avro
                tx = {
                    "transaction_id": row.transaction_id,
                    "account_id": account_id,
                    "amount": Decimal(f"{row.amount:.2f}"),
                    "merchant_id": merchant_id(row.merchant),
                    "merchant_category": row.category,
                    "home_lat": row.home_lat,
                    "home_lon": row.home_lon,
                    "merchant_lat": row.merchant_lat,
                    "merchant_lon": row.merchant_lon,
                    "event_time": from_ms(row.event_ms),
                    "produced_at": from_ms(now_ms()),
                }

                # Publication Kafka
                producer.produce(
                    args.topic,
                    account_id,
                    tx
                )

                sent += 1

                # Vérité terrain : toutes les transactions
                is_fraud = bool(row.is_fraud)

                if is_fraud:
                    frauds += 1

                gt_record = {
                    "transaction_id": row.transaction_id,
                    "account_id": account_id,
                    "rule": "DATASET" if is_fraud else "",
                    "scenario_id": "public",
                    "is_trigger": is_fraud,
                }

                gt.write(
                    json.dumps(gt_record, ensure_ascii=False) + "\n"
                )

                # Journalisation du débit
                now = time.perf_counter()

                if now - last_report >= 1.0:

                    rate = (
                        (sent - sent_at_report)
                        / (now - last_report)
                    )

                    log.info(
                        "envoyés=%d (%.0f msg/s) fraudes=%d",
                        sent,
                        rate,
                        frauds
                    )

                    last_report = now
                    sent_at_report = sent

    except KeyboardInterrupt:
        interrupted = True
        log.warning("interrompu, vidage du buffer ...")

    finally:
        not_delivered = producer.flush()

    elapsed = time.perf_counter() - start

    # Métadonnées du replay
    meta = {
        "source": Path(args.csv).name,
        "rows": sent,
        "frauds": frauds,
        "normal": sent - frauds,
        "skipped_malformed": reader.skipped,
        "seconds": round(elapsed, 1),
        "rate": round(sent / elapsed, 1) if elapsed else 0,
        "interrupted": interrupted,
        "not_delivered": not_delivered,
        "ground_truth": gt_path.name,
    }

    meta_path.write_text(
        json.dumps(meta, indent=2, ensure_ascii=False),
        encoding="utf-8"
    )

    log.info(
        "terminé : %d msg en %.1fs | fraudes=%d | normales=%d "
        "| lignes ignorées=%d | non livrés=%d",
        sent,
        elapsed,
        frauds,
        sent - frauds,
        reader.skipped,
        not_delivered
    )

    log.info("vérité terrain : %s", gt_path)
    log.info("métadonnées : %s", meta_path)


if __name__ == "__main__":
    main()
