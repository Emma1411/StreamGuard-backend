import argparse
import threading
import time

from chaos.common import compose, run_simulator, write_report
from core.config.topics import GROUP_DETECTOR, GROUP_VALIDATOR, TOPIC_RAW, TOPIC_VALID
from core.repositories.lag import LagProbe
from core.utils.logging import get_logger

log = get_logger("chaos.burst")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--rate", type=int, default=500, help="débit de base (rafale = 10x)")
    p.add_argument("--base-seconds", type=int, default=30)
    p.add_argument("--burst-seconds", type=int, default=30)
    p.add_argument("--recovery-seconds", type=int, default=90)
    p.add_argument("--tolerance", type=int, default=24)
    a = p.parse_args()

    compose("--profile", "apps", "up", "-d", "validator", "detector")
    time.sleep(20)
    vprobe, dprobe = LagProbe(GROUP_VALIDATOR, TOPIC_RAW), LagProbe(GROUP_DETECTOR, TOPIC_VALID)

    samples: list[tuple[float, int, int]] = []
    stop = threading.Event()

    def sampler() -> None:
        while not stop.is_set():
            try:
                samples.append((time.time(), vprobe.sample().lag, dprobe.sample().lag))
            except Exception as exc:  # noqa: BLE001
                log.warning("relevé impossible : %s", exc)
            time.sleep(1)

    thread = threading.Thread(target=sampler, daemon=True)
    thread.start()

    t_start = time.time()
    run_simulator(a.rate, a.base_seconds, accounts=200_000)
    t_burst = time.time()
    run_simulator(a.rate * 10, a.burst_seconds, accounts=200_000)
    t_burst_end = time.time()
    run_simulator(a.rate, a.recovery_seconds, accounts=200_000)

    deadline = time.time() + 300
    while time.time() < deadline and not (samples and samples[-1][1] <= a.tolerance and samples[-1][2] <= a.tolerance):
        time.sleep(1)
    stop.set()
    thread.join()

    peak_v = max(samples, key=lambda s: s[1])
    peak_d = max(samples, key=lambda s: s[2])
    recovered = next((s[0] for s in samples if s[0] > t_burst_end and s[1] <= a.tolerance and s[2] <= a.tolerance), None)

    result = {
        "base_rate": a.rate, "burst_rate": a.rate * 10,
        "peak_lag_validator": peak_v[1], "peak_lag_validator_at_s": round(peak_v[0] - t_start, 1),
        "peak_lag_detector": peak_d[2], "peak_lag_detector_at_s": round(peak_d[0] - t_start, 1),
        "burst_started_at_s": round(t_burst - t_start, 1), "burst_ended_at_s": round(t_burst_end - t_start, 1),
        "recovery_seconds_after_burst": round(recovered - t_burst_end, 1) if recovered else None,
        "timeline": [{"t": round(s[0] - t_start, 1), "lag_validator": s[1], "lag_detector": s[2]} for s in samples],
    }
    write_report("burst", result)
    for k, v in result.items():
        if k != "timeline":
            print(f"{k:32} {v}")


if __name__ == "__main__":
    main()