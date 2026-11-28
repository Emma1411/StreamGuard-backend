SEEN_KEY = "seen"


def is_duplicate(state, transaction_id: str, event_ms: int, ttl_ms: int) -> bool:
    """
    Dédoublonnage par compte, avec TTL en temps d'événement.
    `state` est le state store Quix (clé = account_id). Les entrées plus
    vieilles que `ttl_ms` sont purgées à chaque passage : l'état reste borné.
    """
    seen: dict[str, int] = state.get(SEEN_KEY, {})

    newest = max(seen.values(), default=event_ms)
    cutoff = max(newest, event_ms) - ttl_ms
    seen = {tid: ts for tid, ts in seen.items() if ts >= cutoff}

    duplicate = transaction_id in seen
    if not duplicate:
        seen[transaction_id] = event_ms

    state.set(SEEN_KEY, seen)
    return duplicate