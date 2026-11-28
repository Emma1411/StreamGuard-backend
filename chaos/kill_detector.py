
import argparse
import sys
import time

from chaos.common import (
    compose,
    count_messages,
    create_topics,
    docker,
    read_alerts,
    remove_container,
    run_simulator,
    start_detector,
    write_report,
)

from core.config.settings import get_settings
from core.config.topics import GROUP_VALIDATOR, TOPIC_RAW, TOPIC_VALID
from core.repositories.lag import LagProbe, wait_drained
from core.utils.logging import get_logger


log = get_logger("chaos.kill_detector")


def wait_for_progress(
    probe: LagProbe,
    initial_committed: int,
    timeout_s: float = 300,
) -> float:
    """Attend une progression réelle des offsets du Detector."""

    deadline = time.monotonic() + timeout_s

    while time.monotonic() < deadline:
        sample = probe.sample()

        log.info(
            "Detector progress | committed=%s | end=%s | lag=%s",
            sample.committed,
            sample.end,
            sample.lag,
        )

        if sample.committed > initial_committed:
            return sample.committed

        time.sleep(0.1)

    raise TimeoutError("Le Detector n'a pas progressé dans le délai imparti")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Tue le detector en pleine lecture et compare "
            "avec un run sans panne."
        )
    )

    parser.add_argument("--rate", type=int, default=3000)
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument(
        "--kill-at",
        type=float,
        default=0.4,
        help="Fraction de lecture avant de tuer le Detector",
    )
    parser.add_argument("--tolerance", type=int, default=24)

    args = parser.parse_args()

    if args.rate <= 0 or args.duration <= 0:
        parser.error("--rate et --duration doivent être positifs")

    if not 0 < args.kill_at < 1:
        parser.error("--kill-at doit être compris entre 0 et 1")

    if args.tolerance < 0:
        parser.error("--tolerance doit être positif ou nul")

    settings = get_settings()

    run_id = int(time.time())

    alerts_base = f"alerts.base.{run_id}"
    profiles_base = f"account.profile.base.{run_id}"

    alerts_kill = f"alerts.kill.{run_id}"
    profiles_kill = f"account.profile.kill.{run_id}"

    create_topics({
        alerts_base: settings.alerts_partitions,
        alerts_kill: settings.alerts_partitions,
        profiles_base: settings.kafka_partitions,
        profiles_kill: settings.kafka_partitions,
    })

    containers = []
    probe = None

    try:
        # Préparation des services
        compose("--profile", "apps", "stop", "detector", check=False)

        compose(
            "--profile",
            "apps",
            "up",
            "-d",
            "validator",
        )

        # --------------------------------------------------
        # 1/5 : Injection de charge
        # --------------------------------------------------

        log.info("1/5 Injection de charge")

        sim = run_simulator(
            args.rate,
            args.duration,
            fraud_ratio=0.02,
            accounts=100_000,
        )

        with LagProbe(GROUP_VALIDATOR, TOPIC_RAW) as validator_probe:
            validator_result = wait_drained(
                validator_probe,
                args.tolerance,
                timeout_s=900,
            )

        log.info(
            "Validator drained | lag=%s",
            validator_result.lag,
        )

        time.sleep(3)

        # --------------------------------------------------
        # 2/5 : Baseline sans panne
        # --------------------------------------------------

        log.info("2/5 Baseline : Detector sans panne")

        base_group = f"sg-detector-base-{run_id}"
        base_name = f"sg-chaos-base-{run_id}"

        start_detector(
            base_name,
            base_group,
            alerts_base,
            profiles_base,
        )

        containers.append(base_name)

        try:
            with LagProbe(base_group, TOPIC_VALID) as base_probe:
                baseline_result = wait_drained(
                    base_probe,
                    args.tolerance,
                    timeout_s=900,
                )

            log.info(
                "Baseline drained | lag=%s",
                baseline_result.lag,
            )

        finally:
            remove_container(base_name)
            containers.remove(base_name)

        time.sleep(3)

        # --------------------------------------------------
        # 3/5 : Exécution avec panne
        # --------------------------------------------------

        log.info(
            "3/5 Run avec panne : kill à %.0f%% de la lecture",
            args.kill_at * 100,
        )

        kill_group = f"sg-detector-kill-{run_id}"

        name1 = f"sg-chaos-kill-{run_id}-a"

        probe = LagProbe(kill_group, TOPIC_VALID)

        start_detector(
            name1,
            kill_group,
            alerts_kill,
            profiles_kill,
        )

        containers.append(name1)

        initial_sample = probe.sample()

        initial_committed = initial_sample.committed

        span = initial_sample.end - initial_committed

        if span <= 0:
            raise RuntimeError(
                "Aucun backlog disponible pour injecter la panne "
                "du Detector."
            )

        target = initial_committed + args.kill_at * span

        log.info(
            "Offset initial=%s | offset cible=%.0f | end=%s",
            initial_committed,
            target,
            initial_sample.end,
        )

        deadline = time.monotonic() + 600

        while True:
            sample = probe.sample()

            log.info(
                "Lecture Detector | committed=%s | cible=%.0f | lag=%s",
                sample.committed,
                target,
                sample.lag,
            )

            if sample.committed >= target:
                break

            if time.monotonic() > deadline:
                raise TimeoutError(
                    "Le Detector n'a pas atteint le seuil de progression."
                )

            time.sleep(1)

        committed_at_kill = probe.sample().committed

        log.info(
            "Arrêt brutal du Detector à offset=%s",
            committed_at_kill,
        )

        t_kill = time.monotonic()

        docker("kill", name1)

        time.sleep(3)

        remove_container(name1)
        containers.remove(name1)

        # --------------------------------------------------
        # 4/5 : Redémarrage et récupération
        # --------------------------------------------------

        log.info(
            "4/5 Redémarrage : récupération de l'état depuis Kafka"
        )

        name2 = f"sg-chaos-kill-{run_id}-b"

        start_detector(
            name2,
            kill_group,
            alerts_kill,
            profiles_kill,
        )

        containers.append(name2)

        recovered_offset = wait_for_progress(
            probe,
            committed_at_kill,
            timeout_s=300,
        )

        recovery_s = time.monotonic() - t_kill

        log.info(
            "Detector repris | offset=%s | recovery=%.2fs",
            recovered_offset,
            recovery_s,
        )

        recovery_result = wait_drained(
            probe,
            args.tolerance,
            timeout_s=900,
        )

        log.info(
            "Recovery drained | lag=%s",
            recovery_result.lag,
        )

        time.sleep(3)

        remove_container(name2)
        containers.remove(name2)

        probe.close()
        probe = None

        # --------------------------------------------------
        # 5/5 : Comparaison des résultats
        # --------------------------------------------------

        log.info("5/5 Comparaison des alert_id")

        ids_base = [
            alert["alert_id"]
            for alert in read_alerts(alerts_base)
        ]

        ids_kill = [
            alert["alert_id"]
            for alert in read_alerts(alerts_kill)
        ]

        committed_count = count_messages(
            alerts_kill,
            read_committed=True,
        )

        uncommitted_count = count_messages(
            alerts_kill,
            read_committed=False,
        )

        set_base = set(ids_base)
        set_kill = set(ids_kill)

        result = {
            "injected": sim,
            "validator_lag": validator_result.lag,
            "baseline_lag": baseline_result.lag,
            "recovery_lag": recovery_result.lag,
            "alerts_baseline": len(ids_base),
            "alerts_after_kill": len(ids_kill),
            "duplicates_baseline": len(ids_base) - len(set_base),
            "duplicates_after_kill": len(ids_kill) - len(set_kill),
            "missing_after_kill": len(set_base - set_kill),
            "extra_after_kill": len(set_kill - set_base),
            "committed_records": committed_count,
            "uncommitted_records": uncommitted_count,
            "aborted_records_hidden_by_read_committed": (
                max(uncommitted_count - committed_count, 0)
            ),
            "recovery_seconds": round(recovery_s, 2),
            "kill_offset": committed_at_kill,
            "kill_fraction": round(
                (committed_at_kill - initial_committed) / span,
                3,
            ),
        }

        passed = (
            len(set_base) > 0
            and result["duplicates_baseline"] == 0
            and result["duplicates_after_kill"] == 0
            and result["missing_after_kill"] == 0
            and result["extra_after_kill"] == 0
            and result["validator_lag"] <= args.tolerance
            and result["baseline_lag"] <= args.tolerance
            and result["recovery_lag"] <= args.tolerance
        )

        result["passed"] = passed

        report = write_report(
            "kill-detector",
            result,
        )

        print("\n" + "=" * 60)
        print("RÉSULTATS DU CHAOS TEST")
        print("=" * 60)

        for key, value in result.items():
            print(f"{key:45} {value}")

        print("=" * 60)
        print("Rapport :", report)
        print("RÉSULTAT :", "PASS" if passed else "FAIL")
        print("=" * 60)

        sys.exit(0 if passed else 1)

    finally:
        # Nettoyage systématique, même en cas d'erreur.
        if probe is not None:
            probe.close()

        for container in containers:
            log.info("Nettoyage du conteneur : %s", container)
            remove_container(container)

        # Remise en service du Detector principal
        log.info("Remise en service du detector principal")
        compose("--profile", "apps", "up", "-d", "detector", check=False)


if __name__ == "__main__":
    main()
