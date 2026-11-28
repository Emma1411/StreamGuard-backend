import uuid

from simulator.generate import World, make_transaction
from simulator.scenarios.base import Labeled, ScenarioInstance

RULE = "CARD_TESTING"
N_MICRO = 4               # rules.yaml : min_micro_count = 3, micro_amount_max = 5
SPACING_MS = 20_000       # total ~80 s, dans la fenêtre de 300 s
EXPECTED_LEN = N_MICRO + 1


def build(world: World, now_ms: int) -> ScenarioInstance:
    acct = world.new_victim()
    start = now_ms - N_MICRO * SPACING_MS
    items = []
    for k in range(N_MICRO):
        tx = make_transaction(
            acct.account_id, acct.home_lat, acct.home_lon,
            world.rng.uniform(0.5, 3.0), world.random_merchant(acct.city),
            start + k * SPACING_MS, now_ms,
        )
        items.append(Labeled(tx, False))

    big = make_transaction(
        acct.account_id, acct.home_lat, acct.home_lon,
        world.rng.uniform(150, 900), world.random_merchant(acct.city),
        now_ms, now_ms,
    )
    items.append(Labeled(big, True))
    return ScenarioInstance(str(uuid.uuid4()), RULE, items)