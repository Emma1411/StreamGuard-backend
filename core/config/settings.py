from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

ROOT_DIR = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=ROOT_DIR / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    kafka_bootstrap_servers: str = "localhost:9092"
    schema_registry_url: str = "http://localhost:8081"

    kafka_replication_factor: int = 1
    kafka_min_insync_replicas: int = 1
    kafka_partitions: int = 6        # raw, valid, profile (variable de la matrice de benchmarks)
    alerts_partitions: int = 3

    account_hash_salt: str = "change-me"

    schemas_dir: Path = ROOT_DIR / "schemas"


@lru_cache
def get_settings() -> Settings:
    return Settings()