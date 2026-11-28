from core.models.enums import Rule as RuleName
from detector.models.account_state import AccountState
from detector.models.tx_view import TxView
from detector.rules.base import BaseRule, Detection


class CardTestingRule(BaseRule):
    """Au moins N micro-transactions dans la fenêtre, puis une grosse : alerte sur la grosse."""

    name = RuleName.CARD_TESTING

    def __init__(self, micro_amount_max: float, min_micro_count: int,
                 window_seconds: int, big_amount_min: float):
        self.micro_amount_max = micro_amount_max
        self.min_micro_count = min_micro_count
        self.window_ms = window_seconds * 1000
        self.window_seconds = window_seconds
        self.big_amount_min = big_amount_min

    def _micros_in_window(self, state: AccountState, event_ms: int) -> list[int]:
        cutoff = event_ms - self.window_ms
        return [t for t in state.micro_ts if t > cutoff]

    def evaluate(self, tx: TxView, state: AccountState) -> Detection | None:
        if tx.amount < self.big_amount_min:
            return None
        micros = len(self._micros_in_window(state, tx.event_ms))
        if micros >= self.min_micro_count:
            return Detection(
                RuleName.CARD_TESTING,
                score=micros / self.min_micro_count,
                reason=(f"{micros} micro-transactions (≤ {self.micro_amount_max:g} $) en "
                        f"{self.window_seconds} s, puis un achat de {tx.amount:.2f} $"),
            )
        return None

    def update(self, tx: TxView, state: AccountState, fired: set[str]) -> None:
        micros = self._micros_in_window(state, tx.event_ms)
        if tx.amount <= self.micro_amount_max:
            micros.append(tx.event_ms)
        state.micro_ts = micros[-50:]