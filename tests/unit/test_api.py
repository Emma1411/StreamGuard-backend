from api.services.alert_service import AlertHub
from api.utils.sse import format_sse, parse_last_event_id


def alert(rule="VELOCITY", score=1.5, account="a1"):
    return {"rule": rule, "score": score, "account_id": account}


def test_hub_recent_filters_and_order():
    hub = AlertHub(max_recent=3, queue_size=10, latency_samples=10)
    for i, rule in enumerate(["VELOCITY", "CARD_TESTING", "VELOCITY", "AMOUNT_OUTLIER"]):
        hub.publish(alert(rule, score=float(i)), latency_ms=100.0)

    recent = hub.recent(10)
    assert [a["seq"] for a in recent] == [4, 3, 2]          # deque bornée, plus récentes d'abord
    assert [a["seq"] for a in hub.recent(10, rule="VELOCITY")] == [3]
    assert [a["seq"] for a in hub.recent(10, min_score=3.0)] == [4]
    assert hub.total == 4 and hub.by_rule["VELOCITY"] == 2


def test_hub_replay_after_last_event_id():
    hub = AlertHub(10, 10, 10)
    for _ in range(5):
        hub.publish(alert(), 1.0)
    assert [seq for seq, _ in hub.replay_after(3, None, 0.0)] == [4, 5]
    assert hub.replay_after(5, None, 0.0) == []


def test_slow_sse_client_does_not_block_others():
    hub = AlertHub(10, queue_size=2, latency_samples=10)
    slow, fast = hub.subscribe(), hub.subscribe()
    for _ in range(3):
        hub.publish(alert(), 1.0)
        while not fast.empty():
            fast.get_nowait()
    assert slow.qsize() == 2 and hub.dropped_sse == 1
    hub.unsubscribe(slow)
    assert hub.client_count == 1


def test_latency_percentiles():
    hub = AlertHub(10, 10, 100)
    assert hub.latency_percentiles() == {"samples": 0}
    for v in range(1, 101):
        hub.publish(alert(), float(v))
    p = hub.latency_percentiles()
    assert p["samples"] == 100 and p["p50"] in (50, 51) and p["p99"] in (99, 100)


def test_sse_helpers():
    assert format_sse(5, {"a": 1}) == 'id: 5\nevent: alert\ndata: {"a": 1}\n\n'
    assert parse_last_event_id("12") == 12
    assert parse_last_event_id("abc") is None and parse_last_event_id(None) is None