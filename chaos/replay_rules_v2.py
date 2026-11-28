import sys
import time
from collections import Counter

from chaos.common import create_topics, read_alerts, remove_container, start_detector, write_report
from core.config.settings import get_settings
from core.config.topics import GROUP_DETECTOR, TOPIC_ALERTS, TOPIC_VALID
from core.repositories.lag import LagProbe, wait_drained
from core.utils.logging import get_logger

log = get_logger("chaos.replay_v2")


def main() -> None:
    s = get_settings()
    rid = int(time.time())
    alerts_v2, prof_v2 = f"alerts.v2.{rid}", f"account.profile.v2.{rid}"
    create_topics({alerts_v2: s.alerts_partitions, prof_v2: s.kafka_partitions})

    log.info("le detector v1 doit avoir fini de lire transactions.valid")
    wait_drained(LagProbe(GROUP_DETECTOR, TOPIC_VALID), 24)

    group = f"sg-detector-v2-{rid}"
    name = start_detector(f"sg-chaos-v2-{rid}", group, alerts_v2, prof_v2,
                          rules_file="/app/detector/config/rules.v2.yaml")
    wait_drained(LagProbe(group, TOPIC_VALID), 24)
    time.sleep(3)
    remove_container(name)

    v1 = {a["alert_id"]: a for a in read_alerts(TOPIC_ALERTS)}
    v2 = {a["alert_id"]: a for a in read_alerts(alerts_v2)}
    only_v1, only_v2 = set(v1) - set(v2), set(v2) - set(v1)

    by_rule = lambda d: dict(Counter(a["rule"] for a in d.values()))  # noqa: E731
    result = {
        "alerts_v1": len(v1), "alerts_v2": len(v2), "common": len(set(v1) & set(v2)),
        "only_v1": len(only_v1), "only_v2": len(only_v2),
        "by_rule_v1": by_rule(v1), "by_rule_v2": by_rule(v2),
        "only_v1_by_rule": dict(Counter(v1[i]["rule"] for i in only_v1)),
        "only_v2_by_rule": dict(Counter(v2[i]["rule"] for i in only_v2)),
        "rules_changed": "velocity.max_tx 5 -> 4 ; amount_outlier.sigma 4.0 -> 3.0",
    }
    result["passed"] = len(v1) > 0 and len(v2) > 0
    write_report("replay-rules-v2", result)
    for k, v in result.items():
        print(f"{k:20} {v}")
    sys.exit(0 if result["passed"] else 1)


if __name__ == "__main__":
    main()