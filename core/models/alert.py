from datetime import datetime

from pydantic import BaseModel

from core.models.enums import Rule


class Alert(BaseModel):
    alert_id: str
    transaction_id: str
    account_id: str
    rule: Rule
    score: float
    reason: str
    event_time: datetime
    produced_at: datetime
    detected_at: datetime