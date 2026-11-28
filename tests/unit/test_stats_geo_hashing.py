import random
import statistics

import pytest

from core.utils.geo import haversine_km
from core.utils.hashing import hash_account_id, make_alert_id
from core.utils.stats import Welford
from core.utils.time import from_ms, is_late, to_ms

MONTREAL, TORONTO, QUEBEC = (45.5017, -73.5673), (43.6532, -79.3832), (46.8139, -71.2080)


def test_welford_matches_statistics_module():
    rng = random.Random(1)
    xs = [rng.gauss(50, 12) for _ in range(500)]
    w = Welford()
    for x in xs:
        w.update(x)
    assert w.n == 500
    assert w.mean == pytest.approx(statistics.fmean(xs))
    assert w.std == pytest.approx(statistics.stdev(xs))


def test_welford_edge_cases_and_roundtrip():
    assert Welford().std == 0.0
    w = Welford()
    w.update(5.0)
    assert w.std == 0.0
    w.update(7.0)
    assert Welford.from_dict(w.to_dict()) == w


def test_haversine_known_distances():
    assert haversine_km(*MONTREAL, *MONTREAL) == pytest.approx(0.0)
    assert haversine_km(*MONTREAL, *TORONTO) == pytest.approx(504, abs=15)
    assert haversine_km(*MONTREAL, *QUEBEC) == pytest.approx(233, abs=10)
    assert haversine_km(*MONTREAL, *TORONTO) == pytest.approx(haversine_km(*TORONTO, *MONTREAL))


def test_account_hash_is_deterministic_and_hides_raw_id():
    h = hash_account_id("4111111111111111")
    assert h == hash_account_id("4111111111111111")
    assert h != hash_account_id("4111111111111112")
    assert "4111" not in h and len(h) == 32


def test_alert_id_is_deterministic_per_transaction_and_rule():
    assert make_alert_id("t1", "VELOCITY") == make_alert_id("t1", "VELOCITY")
    assert make_alert_id("t1", "VELOCITY") != make_alert_id("t1", "CARD_TESTING")
    assert make_alert_id("t1", "VELOCITY") != make_alert_id("t2", "VELOCITY")


def test_is_late_boundary():
    assert not is_late(70_000, 100_000, 30_000)   # exactement à la limite : pas en retard
    assert is_late(69_999, 100_000, 30_000)


def test_ms_roundtrip():
    assert to_ms(from_ms(1_700_000_000_123)) == 1_700_000_000_123