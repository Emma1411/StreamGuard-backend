from core.utils.time import is_late
from detector.models.account_state import AccountState
from detector.models.tx_view import TxView


def is_late_event(state: AccountState, tx: TxView, grace_ms: int) -> bool:
    """En retard = antérieur au watermark du compte (plus grand event_time vu) de plus que la grace period."""
    if state.watermark_ms == 0:
        return False
    return is_late(tx.event_ms, state.watermark_ms, grace_ms)