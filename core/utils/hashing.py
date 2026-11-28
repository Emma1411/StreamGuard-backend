import hashlib

from core.config.settings import get_settings


def hash_account_id(raw_id: str) -> str:
    """SHA-256 salé. Le pipeline ne voit jamais l'identifiant brut."""
    salt = get_settings().account_hash_salt
    return hashlib.sha256(f"{salt}:{raw_id}".encode("utf-8")).hexdigest()[:32]


def make_alert_id(transaction_id: str, rule: str) -> str:
    """Identifiant déterministe : une redélivrance produit le même alert_id."""
    return hashlib.sha256(f"{transaction_id}:{rule}".encode("utf-8")).hexdigest()[:32]