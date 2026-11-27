from typing import Any


def producer_overrides(
    linger_ms: int | None = None,
    batch_size: int | None = None,
    compression: str | None = None,
) -> dict[str, Any]:
    """Surcharges du producer, utilisées par la matrice de benchmarks."""
    overrides: dict[str, Any] = {}
    if linger_ms is not None:
        overrides["linger.ms"] = linger_ms
    if batch_size is not None:
        overrides["batch.size"] = batch_size
    if compression is not None:
        overrides["compression.type"] = compression
    return overrides