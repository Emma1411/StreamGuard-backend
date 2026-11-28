from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

from core.config.settings import ROOT_DIR


class ApiSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=ROOT_DIR / ".env",
        env_file_encoding="utf-8",
        env_prefix="API_",
        extra="ignore",
    )

    cors_origins: list[str] = ["http://localhost:5173"]
    recent_alerts_max: int = 1000
    latency_samples_max: int = 2000
    sse_queue_size: int = 500
    sse_heartbeat_seconds: float = 15.0
    stats_interval_seconds: float = 2.0
    benchmarks_dir: Path = ROOT_DIR / "benchmarks" / "results"


@lru_cache
def get_api_settings() -> ApiSettings:
    return ApiSettings()