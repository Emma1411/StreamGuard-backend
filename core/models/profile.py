from datetime import datetime

from pydantic import BaseModel


class Profile(BaseModel):
    account_id: str
    n: int
    mean: float
    std: float
    last_event_time: datetime | None = None
    alerts_count: int = 0
    updated_at: datetime