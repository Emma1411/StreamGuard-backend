import math

from core.utils.geo import haversine_km

SPARKOV_CATEGORIES = [
    "entertainment", "food_dining", "gas_transport", "grocery_net", "grocery_pos",
    "health_fitness", "home", "kids_pets", "misc_net", "misc_pos",
    "personal_care", "shopping_net", "shopping_pos", "travel",
]


def feature_names(categories: list[str]) -> list[str]:
    return ["log_amount", "z_amount", "hour_sin", "hour_cos", "log_home_distance_km",
            *[f"cat_{c}" for c in categories]]


def compute_features(
    amount: float, n: int, mean: float, std: float, event_ms: int,
    home_lat: float, home_lon: float, merchant_lat: float, merchant_lon: float,
    category: str, categories: list[str],
) -> list[float]:
    """`n`, `mean`, `std` : profil du compte AVANT cette transaction."""
    z = (amount - mean) / max(std, 10.0) if n >= 5 else 0.0
    z = max(min(z, 50.0), -50.0)
    hour = (event_ms // 3_600_000) % 24
    angle = 2 * math.pi * hour / 24
    distance = haversine_km(home_lat, home_lon, merchant_lat, merchant_lon)

    row = [math.log1p(max(amount, 0.0)), z, math.sin(angle), math.cos(angle), math.log1p(distance)]
    row.extend(1.0 if category == c else 0.0 for c in categories)
    return row