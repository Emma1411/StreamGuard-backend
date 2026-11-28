import pytest

from detector.config.settings import load_rules_config
from detector.models.account_state import AccountState
from detector.models.tx_view import TxView
from detector.services.detection_service import DetectionService
from simulator.generate import World
from simulator.scenarios import card_testing, outlier, travel, velocity

SCENARIOS = {"velocity": velocity, "travel": travel, "card_testing": card_testing, "outlier": outlier}


@pytest.mark.parametrize("seed", range(15))
@pytest.mark.parametrize("name", list(SCENARIOS))
def test_scenario_triggers_exactly_its_rule_on_the_trigger_transaction(name, seed):
    cfg = load_rules_config()
    service = DetectionService(cfg, cfg["runtime"]["grace_seconds"])
    world = World(n_accounts=50, n_merchants=300, seed=seed)
    inst = SCENARIOS[name].build(world, now_ms=1_800_000_000_000)

    state, fired = AccountState(), []
    for item in inst.items:
        out = service.process(TxView.from_avro(item.tx), state)
        fired += [(item.is_trigger, d.rule.value) for d in out.detections]

    assert fired == [(True, inst.rule)]
    assert len(inst.items) == SCENARIOS[name].EXPECTED_LEN