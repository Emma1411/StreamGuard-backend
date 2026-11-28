from functools import lru_cache
from pathlib import Path

import yaml


@lru_cache
def load_validation_config() -> dict:
    path = Path(__file__).with_name("validation.yaml")
    return yaml.safe_load(path.read_text(encoding="utf-8"))