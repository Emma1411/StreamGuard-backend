from dataclasses import dataclass

from core.utils.time import to_ms


@dataclass(frozen=True)
class TxView:
    transaction_id: str
    account_id: str
    amount: float
    merchant_category: str
    home_lat: float
    home_lon: float
    merchant_lat: float
    merchant_lon: float
    event_ms: int
    produced_ms: int

    @classmethod
    def from_avro(cls, d: dict) -> "TxView":
        return cls(
            transaction_id=d["transaction_id"],
            account_id=d["account_id"],
            amount=float(d["amount"]),
            merchant_category=d["merchant_category"],
            home_lat=d["home_lat"],
            home_lon=d["home_lon"],
            merchant_lat=d["merchant_lat"],
            merchant_lon=d["merchant_lon"],
            event_ms=to_ms(d["event_time"]),
            produced_ms=to_ms(d["produced_at"]),
        )