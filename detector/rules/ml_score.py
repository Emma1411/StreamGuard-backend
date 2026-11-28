from core.models.enums import Rule as RuleName
from detector.models.account_state import AccountState
from detector.models.tx_view import TxView
from detector.rules.base import BaseRule, Detection
from detector.services.scoring_service import ScoringService


class MLScoreRule(BaseRule):
    name = RuleName.ML_SCORE

    def __init__(self, scorer: ScoringService):
        self.scorer = scorer

    def evaluate(self, tx: TxView, state: AccountState) -> Detection | None:
        p = self.scorer.score(tx, state.raw_stats)  # profil avant la transaction courante
        if p >= self.scorer.threshold:
            return Detection(
                RuleName.ML_SCORE,
                score=p,
                reason=f"score ML {p:.3f} ≥ seuil {self.scorer.threshold:.3f}",
            )
        return None

    def update(self, tx: TxView, state: AccountState, fired: set[str]) -> None:
        return None  # le profil (raw_stats) est mis à jour par DetectionService