import argparse
import json
import statistics

from chaos.common import RESULTS_DIR


def percentile(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, round(p / 100 * (len(ordered) - 1)))]


def analyze(report: dict, warmup_s: float = 5.0, stable: int = 3, margin: float = 1.5, floor: int = 24) -> dict:
    timeline = report["timeline"]
    t_burst, t_end = report["burst_started_at_s"], report["burst_ended_at_s"]
    out: dict = {}

    for key, label in (("lag_validator", "validator"), ("lag_detector", "detector")):
        base = [s[key] for s in timeline if warmup_s <= s["t"] < t_burst]
        if len(base) < 5:
            out[label] = {"erreur": "phase de base trop courte pour fixer une référence"}
            continue

        threshold = max(margin * percentile(base, 95), floor)
        after = [s for s in timeline if s["t"] >= t_burst]
        peak = max(after, key=lambda s: s[key])

        recovered_at = None
        later = [s for s in timeline if s["t"] >= peak["t"]]
        for i in range(len(later) - stable + 1):
            if all(s[key] <= threshold for s in later[i:i + stable]):
                recovered_at = later[i]["t"]
                break

        entry = {
            "base_median": statistics.median(base),
            "seuil_de_reprise": round(threshold),
            "pic": peak[key],
            "pic_a_t": peak["t"],
            "pic_depuis_debut_rafale_s": round(peak["t"] - t_burst, 1),
        }
        if peak[key] <= threshold:
            entry["reprise"] = "pas de saturation (le pic reste sous le seuil)"
        elif recovered_at is None:
            entry["reprise"] = "non revenue au niveau de base avant la fin de la mesure"
        else:
            entry["reprise_apres_fin_rafale_s"] = round(recovered_at - t_end, 1)
        out[label] = entry

    return out


def coarse_timeline(report: dict, step_s: float = 5.0) -> list[str]:
    rows, next_t = [], 0.0
    for s in report["timeline"]:
        if s["t"] >= next_t:
            rows.append(f"  t={s['t']:6.1f}s  validator={s['lag_validator']:>7,}  detector={s['lag_detector']:>7,}")
            next_t = s["t"] + step_s
    return rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--file", help="rapport chaos-burst-*.json (défaut : le plus récent)")
    args = parser.parse_args()

    files = sorted(RESULTS_DIR.glob("chaos-burst-*.json"))
    if not args.file and not files:
        raise SystemExit(f"aucun rapport dans {RESULTS_DIR}")
    path = args.file or files[-1]
    report = json.loads(open(path, encoding="utf-8").read())

    print(f"rapport : {path}")
    print(f"rafale : {report['base_rate']} -> {report['burst_rate']} msg/s, "
          f"de t={report['burst_started_at_s']} s à t={report['burst_ended_at_s']} s\n")
    for label, entry in analyze(report).items():
        print(label)
        for k, v in entry.items():
            print(f"  {k:28} {v}")
    print("\nchronologie (un relevé toutes les 5 s) :")
    print("\n".join(coarse_timeline(report)))


if __name__ == "__main__":
    main()