import argparse
import time

from confluent_kafka import Consumer, TopicPartition

from core.config.settings import get_settings


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--group", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--interval", type=float, default=1.0)
    args = parser.parse_args()

    consumer = Consumer(
        {
            "bootstrap.servers": get_settings().kafka_bootstrap_servers,
            "group.id": args.group,
            "enable.auto.commit": False,
        }
    )
    partitions = list(consumer.list_topics(args.topic, timeout=10).topics[args.topic].partitions)

    prev_committed = None
    prev_time = None
    initial_lag = None
    t_first = None
    max_rate = 0.0

    try:
        while True:
            tps = [TopicPartition(args.topic, p) for p in partitions]
            committed = {tp.partition: tp.offset for tp in consumer.committed(tps, timeout=10)}

            total_lag = 0
            total_committed = 0
            for p in partitions:
                low, high = consumer.get_watermark_offsets(TopicPartition(args.topic, p), timeout=10)
                c = committed[p] if committed[p] >= 0 else low
                total_lag += max(high - c, 0)
                total_committed += c

            now = time.monotonic()
            rate = 0.0
            if prev_committed is not None:
                rate = (total_committed - prev_committed) / (now - prev_time)
            max_rate = max(max_rate, rate)

            if initial_lag is None:
                initial_lag = total_lag
            if t_first is None and total_lag < initial_lag:
                t_first = prev_time if prev_time is not None else now

            print(f"lag={total_lag:>10,}  consommation={rate:>8,.0f} msg/s")

            if t_first is not None and total_lag == 0:
                elapsed = now - t_first
                print("-" * 50)
                print(f"messages traités : {initial_lag:,}")
                print(f"durée de vidage  : {elapsed:.1f} s")
                print(f"débit moyen      : {initial_lag / elapsed:,.0f} msg/s")
                print(f"débit max        : {max_rate:,.0f} msg/s")
                break

            prev_committed, prev_time = total_committed, now
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()