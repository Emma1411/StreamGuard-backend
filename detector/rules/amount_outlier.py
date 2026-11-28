import math

from core.models.enums import Rule as RuleName
from detector.models.account_state import AccountState
from detector.models.tx_view import TxView
from detector.rules.base import BaseRule, Detection


class AmountOutlierRule(BaseRule):
    """Écart au profil du compte, en espace logarithmique (montants log-normaux)."""

    name = RuleName.AMOUNT_OUTLIER

    def __init__(self, sigma: float, min_history: int, min_amount: float, min_log_std: float):
        self.sigma = sigma
        self.min_history = min_history
        self.min_amount = min_amount
        self.min_log_std = min_log_std

    def evaluate(self, tx: TxView, state: AccountState) -> Detection | None:
        stats = state.log_stats
        if stats.n < self.min_history or tx.amount < self.min_amount:
            return None  # démarrage à froid / montant trop faible pour être intéressant

        std = max(stats.std, self.min_log_std)
        z = (math.log(max(tx.amount, 0.01)) - stats.mean) / std
        if z > self.sigma:
            typical = math.exp(stats.mean)
            return Detection(
                RuleName.AMOUNT_OUTLIER,
                score=z,
                reason=f"montant {tx.amount:.2f} $ à {z:.1f} écarts-types du profil (typique ≈ {typical:.2f} $)",
            )
        return None

    def update(self, tx: TxView, state: AccountState, fired: set[str]) -> None:
        if self.name.value not in fired:  # un montant aberrant ne pollue pas le profil
            state.log_stats.update(math.log(max(tx.amount, 0.01)))