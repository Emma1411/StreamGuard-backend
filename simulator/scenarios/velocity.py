import uuid

from simulator.generate import World, make_transaction
from simulator.scenarios.base import Labeled, ScenarioInstance

RULE = "VELOCITY"
BURST = 8                 # rules.yaml : max_tx = 5, window = 60 s
SPACING_MS = 5_000
TRIGGER_INDEX = 5         # la 6e transaction dépasse 5 dans la fenêtre
EXPECTED_LEN = BURST


def build(world: World, now_ms: int) -> ScenarioInstance:
    acct = world.new_victim()
    start = now_ms - (BURST - 1) * SPACING_MS
    items = []
    for k in range(BURST):
        tx = make_transaction(
            acct.account_id, acct.home_lat, acct.home_lon,
            world.rng.uniform(5, 60),
            world.random_merchant(acct.city),
            start + k * SPACING_MS, now_ms,
        )
        items.append(Labeled(tx, k == TRIGGER_INDEX))
    return ScenarioInstance(str(uuid.uuid4()), RULE, items)