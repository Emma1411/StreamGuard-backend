import os
from functools import lru_cache
from pathlib import Path

import yaml


@lru_cache
def load_rules_config() -> dict:
    """RULES_FILE permet de charger une autre version des règles (rejeu v2)."""
    path = Path(os.getenv("RULES_FILE") or Path(__file__).with_name("rules.yaml"))
    return yaml.safe_load(path.read_text(encoding="utf-8"))