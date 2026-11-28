import uuid

from core.utils.geo import haversine_km
from simulator.generate import CITIES, World, make_transaction
from simulator.scenarios.base import Labeled, ScenarioInstance

RULE = "IMPOSSIBLE_TRAVEL"
GAP_MS = 15 * 60 * 1000   # 15 min
MIN_DISTANCE_KM = 1500    # >= 6000 km/h, très au-dessus de max_speed_kmh = 900
EXPECTED_LEN = 2


def build(world: World, now_ms: int) -> ScenarioInstance:
    acct = world.new_victim()
    far = [
        i for i, (_, lat, lon, _) in enumerate(CITIES)
        if haversine_km(acct.home_lat, acct.home_lon, lat, lon) > MIN_DISTANCE_KM
    ]
    far_city = world.rng.choice(far)

    tx1 = make_transaction(
        acct.account_id, acct.home_lat, acct.home_lon,
        world.rng.uniform(10, 80), world.random_merchant(acct.city),
        now_ms - GAP_MS, now_ms,
    )
    tx2 = make_transaction(
        acct.account_id, acct.home_lat, acct.home_lon,
        world.rng.uniform(10, 80), world.random_merchant(far_city),
        now_ms, now_ms,
    )
    return ScenarioInstance(str(uuid.uuid4()), RULE, [Labeled(tx1, False), Labeled(tx2, True)])