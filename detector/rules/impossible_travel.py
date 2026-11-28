from core.models.enums import Rule as RuleName
from core.utils.geo import haversine_km
from detector.models.account_state import AccountState
from detector.models.tx_view import TxView
from detector.rules.base import BaseRule, Detection


class ImpossibleTravelRule(BaseRule):
    name = RuleName.IMPOSSIBLE_TRAVEL

    def __init__(self, max_speed_kmh: float, min_distance_km: float):
        self.max_speed_kmh = max_speed_kmh
        self.min_distance_km = min_distance_km

    def evaluate(self, tx: TxView, state: AccountState) -> Detection | None:
        if state.last_lat is None or state.last_event_ms is None:
            return None

        distance = haversine_km(state.last_lat, state.last_lon, tx.merchant_lat, tx.merchant_lon)
        if distance < self.min_distance_km:
            return None

        dt_ms = abs(tx.event_ms - state.last_event_ms)
        hours = max(dt_ms, 1000) / 3_600_000  # plancher de 1 s pour éviter la division par zéro
        speed = distance / hours
        if speed > self.max_speed_kmh:
            return Detection(
                RuleName.IMPOSSIBLE_TRAVEL,
                score=speed / self.max_speed_kmh,
                reason=f"{distance:.0f} km en {dt_ms / 60000:.1f} min (≈ {speed:.0f} km/h)",
            )
        return None

    def update(self, tx: TxView, state: AccountState, fired: set[str]) -> None:
        if state.last_event_ms is None or tx.event_ms >= state.last_event_ms:
            state.last_lat = tx.merchant_lat
            state.last_lon = tx.merchant_lon
            state.last_event_ms = tx.event_ms