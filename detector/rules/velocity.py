from core.models.enums import Rule as RuleName
from detector.models.account_state import AccountState
from detector.models.tx_view import TxView
from detector.rules.base import BaseRule, Detection


class VelocityRule(BaseRule):
    name = RuleName.VELOCITY

    def __init__(self, max_tx: int, window_seconds: int):
        self.max_tx = max_tx
        self.window_ms = window_seconds * 1000
        self.window_seconds = window_seconds

    def _in_window(self, state: AccountState, event_ms: int) -> list[int]:
        cutoff = event_ms - self.window_ms
        return [t for t in state.recent_ts if t > cutoff]

    def evaluate(self, tx: TxView, state: AccountState) -> Detection | None:
        count = len(self._in_window(state, tx.event_ms)) + 1
        if count == self.max_tx + 1:  # franchissement du seuil : une seule alerte par rafale
            return Detection(
                RuleName.VELOCITY,
                score=count / self.max_tx,
                reason=f"{count} transactions en {self.window_seconds} s (maximum {self.max_tx})",
            )
        return None

    def update(self, tx: TxView, state: AccountState, fired: set[str]) -> None:
        window = self._in_window(state, tx.event_ms)
        window.append(tx.event_ms)
        state.recent_ts = window[-(self.max_tx * 4):]