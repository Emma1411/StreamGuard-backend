from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel


class Transaction(BaseModel):
    transaction_id: str
    account_id: str
    amount: Decimal
    merchant_id: str
    merchant_category: str
    home_lat: float
    home_lon: float
    merchant_lat: float
    merchant_lon: float
    event_time: datetime
    produced_at: datetime