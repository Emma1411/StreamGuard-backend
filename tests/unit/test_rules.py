import pytest

from detector.models.account_state import AccountState
from detector.models.tx_view import TxView
from detector.services.detection_service import DetectionService

CFG = {
    "velocity": {"max_tx": 5, "window_seconds": 60},
    "amount_outlier": {"sigma": 4.0, "min_history": 20, "min_amount": 100, "min_log_std": 0.1},
    "impossible_travel": {"max_speed_kmh": 900, "min_distance_km": 100},
    "card_testing": {"micro_amount_max": 5, "min_micro_count": 3, "window_seconds": 300, "big_amount_min": 100},
}
MTL, VAN = (45.5017, -73.5673), (49.2827, -123.1207)


def tv(i, amount=20.0, t=0, loc=MTL):
    return TxView(transaction_id=f"t{i}", account_id="a", amount=amount, merchant_category="grocery",
                  home_lat=45.5, home_lon=-73.5, merchant_lat=loc[0], merchant_lon=loc[1],
                  event_ms=t, produced_ms=t)


@pytest.fixture
def svc():
    return DetectionService(CFG, grace_seconds=30)


def feed(svc, txs):
    state, fired = AccountState(), []
    for tx in txs:
        out = svc.process(tx, state)
        fired += [(tx.transaction_id, d.rule.value) for d in out.detections]
    return fired, state


def test_velocity_alerts_once_when_threshold_is_crossed(svc):
    fired, _ = feed(svc, [tv(i, t=i * 5_000) for i in range(8)])
    assert fired == [("t5", "VELOCITY")]


def test_velocity_window_is_exact(svc):
    base = [tv(i, t=i * 1_000) for i in range(5)]
    fired, _ = feed(svc, base + [tv(5, t=60_000)])      # t=0 sort de la fenêtre (borne exclue)
    assert fired == []
    fired, _ = feed(svc, base + [tv(5, t=59_999)])
    assert fired == [("t5", "VELOCITY")]


def test_velocity_slow_traffic_is_ignored(svc):
    assert feed(svc, [tv(i, t=i * 20_000) for i in range(10)])[0] == []


def test_amount_outlier_needs_history_and_does_not_pollute_profile(svc):
    cold, _ = feed(svc, [tv(i, 40.0, i * 20_000) for i in range(10)] + [tv(99, 3000.0, 300_000)])
    assert cold == []

    warm = [tv(i, 40.0, i * 20_000) for i in range(25)]
    fired, state = feed(svc, warm + [tv(99, 3000.0, 600_000)])
    assert fired == [("t99", "AMOUNT_OUTLIER")]
    assert state.log_stats.n == 25


def test_amount_below_min_amount_is_not_an_outlier(svc):
    warm = [tv(i, 5.0, i * 20_000) for i in range(25)]
    assert feed(svc, warm + [tv(99, 99.0, 600_000)])[0] == []


def test_impossible_travel(svc):
    fired, _ = feed(svc, [tv(1, t=0, loc=MTL), tv(2, t=15 * 60_000, loc=VAN)])
    assert fired == [("t2", "IMPOSSIBLE_TRAVEL")]
    assert feed(svc, [tv(1, t=0, loc=MTL), tv(2, t=10 * 3_600_000, loc=VAN)])[0] == []   # ~370 km/h
    assert feed(svc, [tv(1, t=0, loc=MTL), tv(2, t=1_000, loc=(45.51, -73.56))])[0] == []  # trop proche


def test_card_testing(svc):
    micros = [tv(i, 2.0, i * 20_000) for i in range(3)]
    assert feed(svc, micros + [tv(9, 400.0, 100_000)])[0] == [("t9", "CARD_TESTING")]
    assert feed(svc, micros[:2] + [tv(9, 400.0, 100_000)])[0] == []
    assert feed(svc, micros + [tv(9, 400.0, 3_000_000)])[0] == []        # micros hors fenêtre
    assert feed(svc, micros + [tv(9, 50.0, 100_000)])[0] == []           # pas assez gros


def test_late_event_is_counted_but_does_not_touch_state(svc):
    state = AccountState()
    svc.process(tv(1, t=100_000), state)
    snapshot = state.to_dict()

    late = svc.process(tv(2, t=100_000 - 31_000), state)
    assert late.late and late.detections == []
    assert state.to_dict() == snapshot

    assert not svc.process(tv(3, t=100_000 - 29_000), state).late