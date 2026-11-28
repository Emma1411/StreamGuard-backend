from abc import ABC, abstractmethod
from dataclasses import dataclass

from core.models.enums import Rule as RuleName
from detector.models.account_state import AccountState
from detector.models.tx_view import TxView


@dataclass(frozen=True)
class Detection:
    rule: RuleName
    score: float
    reason: str


class BaseRule(ABC):
    name: RuleName

    @abstractmethod
    def evaluate(self, tx: TxView, state: AccountState) -> Detection | None:
        """Lecture seule : décide si la transaction déclenche la règle."""

    @abstractmethod
    def update(self, tx: TxView, state: AccountState, fired: set[str]) -> None:
        """Met à jour l'état de la règle, après l'évaluation de TOUTES les règles."""