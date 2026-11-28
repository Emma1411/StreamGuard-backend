from dataclasses import dataclass, field
from pathlib import Path

from core.config.settings import ROOT_DIR
from core.utils.logging import get_logger
from detector.middlewares.late_events import is_late_event
from detector.models.account_state import AccountState
from detector.models.tx_view import TxView
from detector.rules.amount_outlier import AmountOutlierRule
from detector.rules.base import Detection
from detector.rules.card_testing import CardTestingRule
from detector.rules.impossible_travel import ImpossibleTravelRule
from detector.rules.ml_score import MLScoreRule
from detector.rules.velocity import VelocityRule
from detector.services.scoring_service import ScoringService

log = get_logger("detection")


@dataclass
class Outcome:
    detections: list[Detection] = field(default_factory=list)
    late: bool = False


class DetectionService:
    def __init__(self, rules_cfg: dict, grace_seconds: float):
        self.grace_ms = int(grace_seconds * 1000)
        self.rules = [
            VelocityRule(**rules_cfg["velocity"]),
            AmountOutlierRule(**rules_cfg["amount_outlier"]),
            ImpossibleTravelRule(**rules_cfg["impossible_travel"]),
            CardTestingRule(**rules_cfg["card_testing"]),
        ]

        ml = rules_cfg.get("ml_score") or {}
        if ml.get("enabled"):
            path = Path(ml["model_path"])
            path = path if path.is_absolute() else ROOT_DIR / path
            if path.exists():
                self.rules.append(MLScoreRule(ScoringService(path)))
                log.info("règle ML_SCORE activée (%s)", path)
            else:
                log.warning("ml_score activé mais modèle introuvable : %s", path)

    def process(self, tx: TxView, state: AccountState) -> Outcome:
        if is_late_event(state, tx, self.grace_ms):
            return Outcome(late=True)

        detections = [d for r in self.rules if (d := r.evaluate(tx, state)) is not None]
        fired = {d.rule.value for d in detections}

        for rule in self.rules:
            rule.update(tx, state, fired)

        state.watermark_ms = max(state.watermark_ms, tx.event_ms)
        state.raw_stats.update(tx.amount)
        state.tx_count += 1
        state.alerts_count += len(detections)
        return Outcome(detections=detections)