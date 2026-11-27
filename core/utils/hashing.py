import hashlib

from core.config.settings import get_settings


def hash_account_id(raw_id: str) -> str:
    """SHA-256 salé. Le pipeline ne voit jamais l'identifiant brut."""
    salt = get_settings().account_hash_salt
    return hashlib.sha256(f"{salt}:{raw_id}".encode("utf-8")).hexdigest()[:32]