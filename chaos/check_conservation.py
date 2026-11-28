import argparse
import sys

from chaos.common import count_messages, topic_size
from core.config.topics import GROUP_VALIDATOR, TOPIC_DLQ, TOPIC_RAW, TOPIC_VALID
from core.repositories.lag import LagProbe, wait_drained


def main() -> None:
    parser = argparse.ArgumentParser(description="Vérifie raw == valid + dlq une fois le validator à jour")
    parser.add_argument("--tolerance", type=int, default=0,
                        help="lag toléré sur transactions.raw (0 : aucun marqueur de transaction dans ce topic)")
    args = parser.parse_args()

    with LagProbe(GROUP_VALIDATOR, TOPIC_RAW) as probe:
        wait_drained(probe, args.tolerance, timeout_s=300)

    raw = topic_size(TOPIC_RAW)
    valid = count_messages(TOPIC_VALID)   # read_committed : les écritures annulées ne comptent pas
    dlq = count_messages(TOPIC_DLQ)

    print(f"transactions.raw   : {raw:>10,}")
    print(f"transactions.valid : {valid:>10,}")
    print(f"transactions.dlq   : {dlq:>10,}")
    print(f"valid + dlq        : {valid + dlq:>10,}")
    print(f"écart              : {raw - valid - dlq:>10,}")
    ok = raw == valid + dlq
    print("RÉSULTAT :", "PASS (aucun message perdu ni dupliqué)" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()