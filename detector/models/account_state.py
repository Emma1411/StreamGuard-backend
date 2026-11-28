from dataclasses import dataclass, field

from core.utils.stats import Welford


@dataclass
class AccountState:
    watermark_ms: int = 0
    tx_count: int = 0
    alerts_count: int = 0
    recent_ts: list[int] = field(default_factory=list)   # vélocité
    micro_ts: list[int] = field(default_factory=list)    # card testing
    log_stats: Welford = field(default_factory=Welford)  # règle AMOUNT_OUTLIER
    raw_stats: Welford = field(default_factory=Welford)  # profil publié
    last_lat: float | None = None
    last_lon: float | None = None
    last_event_ms: int | None = None

    def to_dict(self) -> dict:
        return {
            "watermark_ms": self.watermark_ms,
            "tx_count": self.tx_count,
            "alerts_count": self.alerts_count,
            "recent_ts": self.recent_ts,
            "micro_ts": self.micro_ts,
            "log_stats": self.log_stats.to_dict(),
            "raw_stats": self.raw_stats.to_dict(),
            "last_lat": self.last_lat,
            "last_lon": self.last_lon,
            "last_event_ms": self.last_event_ms,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "AccountState":
        return cls(
            watermark_ms=d.get("watermark_ms", 0),
            tx_count=d.get("tx_count", 0),
            alerts_count=d.get("alerts_count", 0),
            recent_ts=d.get("recent_ts", []),
            micro_ts=d.get("micro_ts", []),
            log_stats=Welford.from_dict(d["log_stats"]) if "log_stats" in d else Welford(),
            raw_stats=Welford.from_dict(d["raw_stats"]) if "raw_stats" in d else Welford(),
            last_lat=d.get("last_lat"),
            last_lon=d.get("last_lon"),
            last_event_ms=d.get("last_event_ms"),
        )