import uuid

from simulator.generate import World, make_transaction
from simulator.scenarios.base import Labeled, ScenarioInstance

RULE = "AMOUNT_OUTLIER"
WARMUP = 25               # rules.yaml : min_history = 20
SPACING_MS = 20_000       # 3 tx/min, pas de vélocité
EXPECTED_LEN = WARMUP + 1


def build(world: World, now_ms: int) -> ScenarioInstance:
    acct = world.new_victim()
    start = now_ms - WARMUP * SPACING_MS
    items = []
    for k in range(WARMUP):
        amount = max(5.0, world.rng.gauss(40, 8))
        tx = make_transaction(
            acct.account_id, acct.home_lat, acct.home_lon,
            amount, world.random_merchant(acct.city),
            start + k * SPACING_MS, now_ms,
        )
        items.append(Labeled(tx, False))

    spike = make_transaction(
        acct.account_id, acct.home_lat, acct.home_lon,
        world.rng.uniform(1200, 3000), world.random_merchant(acct.city),
        now_ms, now_ms,
    )
    items.append(Labeled(spike, True))
    return ScenarioInstance(str(uuid.uuid4()), RULE, items)