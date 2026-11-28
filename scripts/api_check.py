import json
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import Counter

from core.config.topics import TOPIC_RAW
from core.repositories.producer import AvroProducer
from core.utils.hashing import make_alert_id
from simulator.generate import World
from simulator.scenarios import card_testing, outlier, travel, velocity

API = "http://localhost:8000"
SCENARIOS = {"VELOCITY": velocity, "IMPOSSIBLE_TRAVEL": travel,
             "CARD_TESTING": card_testing, "AMOUNT_OUTLIER": outlier}


def get(path: str, timeout: float = 10):
    try:
        with urllib.request.urlopen(API + path, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        body = exc.read()
        return exc.code, (json.loads(body) if body else {})


def wait_for(predicate, timeout_s: float, interval: float = 0.5) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


class SseClient(threading.Thread):
    def __init__(self, path: str, headers: dict | None = None):
        super().__init__(daemon=True)
        self.path, self.headers = path, headers or {}
        self.events: list[tuple[int, dict]] = []
        self.connected = threading.Event()
        self._stop = threading.Event()
        self._resp = None

    def run(self) -> None:
        request = urllib.request.Request(API + self.path, headers=self.headers)
        try:
            self._resp = urllib.request.urlopen(request, timeout=40)
            self.connected.set()
            event_id, data = None, None
            for raw in self._resp:
                if self._stop.is_set():
                    break
                line = raw.decode("utf-8").rstrip("\r\n")
                if line.startswith("id:"):
                    event_id = int(line[3:].strip())
                elif line.startswith("data:"):
                    data = json.loads(line[5:].strip())
                elif line == "" and data is not None:
                    self.events.append((event_id, data))
                    event_id, data = None, None
        except Exception:  # noqa: BLE001 - fermeture volontaire ou coupure : le test le constatera
            pass

    def close(self) -> None:
        self._stop.set()
        try:
            if self._resp:
                self._resp.close()
        except Exception:  # noqa: BLE001
            pass


def main() -> None:
    results: list[bool] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        results.append(bool(ok))
        print(f"[{'OK  ' if ok else 'FAIL'}] {name}" + (f" | {detail}" if detail else ""))

    try:
        status, health = get("/health")
    except Exception as exc:  # noqa: BLE001
        sys.exit(f"API injoignable sur {API} : {exc}\n(docker compose --profile apps up -d)")
    check("GET /health", status == 200 and health.get("status") == "ok", json.dumps(health))
    if health.get("status") != "ok":
        sys.exit("API dégradée : vérifie docker compose --profile apps ps")

    status, _ = get("/alerts/recent?rule=NOPE")
    check("règle inconnue -> 422", status == 422, f"HTTP {status}")
    status, _ = get("/accounts/inconnu/profile")
    check("compte inconnu -> 404", status == 404, f"HTTP {status}")

    # --- flux SSE (tous les types, puis filtré) ---
    stream_all = SseClient("/stream/alerts")
    stream_ct = SseClient("/stream/alerts?rule=CARD_TESTING")
    stream_all.start()
    stream_ct.start()
    connected = stream_all.connected.wait(10) and stream_ct.connected.wait(10)
    check("flux SSE : connexion", connected)
    if not connected:
        sys.exit("connexion SSE impossible")
    time.sleep(1)  # laisse l'abonnement s'enregistrer côté API

    run = int(time.time())
    world = World(n_accounts=100, n_merchants=500, seed=run)
    producer = AvroProducer("transaction")
    expected: dict[tuple[str, str], str] = {}  # (compte, règle) -> transaction attendue
    now_ms = int(time.time() * 1000)
    for rule, module in SCENARIOS.items():
        instance = module.build(world, now_ms)
        for item in instance.items:
            producer.produce(TOPIC_RAW, item.tx["account_id"], item.tx)
            if item.is_trigger:
                expected[(item.tx["account_id"], rule)] = item.tx["transaction_id"]
    producer.flush()
    print(f"envoyé : {len(SCENARIOS)} scénarios, alertes attendues : {len(expected)}")

    def mine() -> list[tuple[int, dict]]:
        return [(i, d) for i, d in stream_all.events if (d["account_id"], d["rule"]) in expected]

    ok = wait_for(lambda: len({(d["account_id"], d["rule"]) for _, d in mine()}) >= len(expected), 60)
    check(f"SSE : {len(expected)} alertes reçues en direct", ok,
          f"{len({(d['account_id'], d['rule']) for _, d in mine()})}/{len(expected)}")

    ids = [i for i, _ in stream_all.events]
    check("SSE : identifiants strictement croissants", all(a < b for a, b in zip(ids, ids[1:])))
    counts = Counter((d["account_id"], d["rule"]) for _, d in mine())
    check("SSE : une seule alerte par scénario", bool(counts) and all(n == 1 for n in counts.values()), str(dict(counts)) if any(n != 1 for n in counts.values()) else "")
    wrong = [key for _, d in mine() for key in [(d["account_id"], d["rule"])]
             if d["alert_id"] != make_alert_id(expected[key], key[1]) or d["transaction_id"] != expected[key]]
    check("alert_id déterministe, sur la transaction attendue", not wrong)

    ct_rules = {d["rule"] for _, d in stream_ct.events}
    check("SSE filtré rule=CARD_TESTING", bool(stream_ct.events) and ct_rules == {"CARD_TESTING"},
          f"règles reçues : {sorted(ct_rules)}")

    # --- REST ---
    victim = next(account for (account, rule) in expected if rule == "CARD_TESTING")
    status, recent = get("/alerts/recent?rule=CARD_TESTING&limit=200")
    check("GET /alerts/recent?rule= : filtre et contenu",
          status == 200 and bool(recent) and all(a["rule"] == "CARD_TESTING" for a in recent)
          and any(a["account_id"] == victim for a in recent))
    status, nothing = get("/alerts/recent?min_score=100000")
    check("min_score très élevé -> liste vide", status == 200 and nothing == [])

    status, account_alerts = get(f"/accounts/{victim}/alerts")
    check("GET /accounts/{id}/alerts",
          status == 200 and bool(account_alerts) and all(a["account_id"] == victim for a in account_alerts))

    profile: dict = {}

    def profile_ready() -> bool:
        nonlocal profile
        code, body = get(f"/accounts/{victim}/profile")
        if code == 200:
            profile = body
        return code == 200

    ok = wait_for(profile_ready, 30, 1.0)
    check("GET /accounts/{id}/profile", ok and profile.get("account_id") == victim
          and profile.get("alerts_count", 0) >= 1, json.dumps(profile))

    # --- reprise Last-Event-ID ---
    last_id = max(ids, default=0)
    stream_all.close()
    stream_ct.close()

    instance = velocity.build(World(100, 500, seed=run + 1), int(time.time() * 1000))
    missed_account = instance.items[0].tx["account_id"]
    for item in instance.items:
        producer.produce(TOPIC_RAW, item.tx["account_id"], item.tx)
    producer.flush()

    ok = wait_for(lambda: any(a["account_id"] == missed_account for a in get("/alerts/recent?limit=500")[1]), 45)
    check("alerte produite pendant la déconnexion, visible côté API", ok)

    replay = SseClient("/stream/alerts", {"Last-Event-ID": str(last_id)})
    replay.start()
    replay.connected.wait(10)
    time.sleep(2)
    replay_ids = [i for i, _ in replay.events]
    check("reprise Last-Event-ID : alerte manquée rejouée",
          any(d["account_id"] == missed_account for _, d in replay.events))
    check("reprise : aucun id <= Last-Event-ID, pas de doublon",
          all(i > last_id for i in replay_ids) and len(replay_ids) == len(set(replay_ids)),
          f"last_id={last_id}, reçus={replay_ids[:5]}...")
    replay.close()

    # --- /stats et /benchmarks ---
    def stats_ready() -> bool:
        code, body = get("/stats")
        pipeline = body.get("pipeline", {}) if code == 200 else {}
        return bool(pipeline.get("validator")) and bool(pipeline.get("detector"))

    check("GET /stats : étages validator et detector", wait_for(stats_ready, 15, 1.0))
    _, stats = get("/stats")
    latency = stats.get("alert_latency_ms", {})
    check("GET /stats : alertes comptées et latence échantillonnée",
          stats.get("alerts_total", 0) >= len(expected) and latency.get("samples", 0) > 0,
          json.dumps({k: stats.get(k) for k in ("alerts_total", "alert_latency_ms", "pipeline")}))
    status, bench = get("/benchmarks")
    check("GET /benchmarks", status == 200 and "count" in bench, f"{bench.get('count')} fichiers")

    print(f"\n{sum(results)}/{len(results)} vérifications réussies")
    print("RÉSULTAT :", "PASS" if all(results) else "FAIL")
    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()