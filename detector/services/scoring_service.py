import json
import math
from pathlib import Path

from core.utils.features import compute_features
from core.utils.stats import Welford
from detector.models.tx_view import TxView


class ScoringService:
    """Régression logistique exportée en JSON : un produit scalaire, sans dépendance sklearn."""

    def __init__(self, model_path: Path):
        model = json.loads(model_path.read_text(encoding="utf-8"))
        self.categories: list[str] = model["categories"]
        self.coef: list[float] = model["coef"]
        self.intercept: float = model["intercept"]
        self.mean: list[float] = model["scaler_mean"]
        self.scale: list[float] = model["scaler_scale"]
        self.threshold: float = model["threshold"]

    def score(self, tx: TxView, stats: Welford) -> float:
        x = compute_features(
            tx.amount, stats.n, stats.mean, stats.std, tx.event_ms,
            tx.home_lat, tx.home_lon, tx.merchant_lat, tx.merchant_lon,
            tx.merchant_category, self.categories,
        )
        z = self.intercept
        for value, w, m, s in zip(x, self.coef, self.mean, self.scale):
            z += w * (value - m) / s
        z = max(min(z, 60.0), -60.0)
        return 1.0 / (1.0 + math.exp(-z))