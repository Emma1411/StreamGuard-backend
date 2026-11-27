import math
import random
import time
import uuid
from dataclasses import dataclass
from decimal import Decimal

import numpy as np

from core.utils.hashing import hash_account_id
from core.utils.time import from_ms

# (nom, lat, lon, poids)
CITIES = [
    ("Montréal", 45.5017, -73.5673, 0.28),
    ("Québec", 46.8139, -71.2080, 0.10),
    ("Laval", 45.6066, -73.7124, 0.06),
    ("Longueuil", 45.5312, -73.5181, 0.05),
    ("Gatineau", 45.4765, -75.7013, 0.04),
    ("Sherbrooke", 45.4010, -71.8824, 0.03),
    ("Ottawa", 45.4215, -75.6972, 0.07),
    ("Toronto", 43.6532, -79.3832, 0.14),
    ("Halifax", 44.6488, -63.5752, 0.04),
    ("Winnipeg", 49.8951, -97.1384, 0.04),
    ("Calgary", 51.0447, -114.0719, 0.07),
    ("Vancouver", 49.2827, -123.1207, 0.08),
]

CATEGORIES = [
    "grocery", "restaurant", "fuel", "pharmacy", "clothing",
    "electronics", "transport", "entertainment", "online_services", "travel",
]

# (merchant_id, category, lat, lon)
Merchant = tuple[str, str, float, float]


@dataclass(frozen=True)
class Account:
    account_id: str
    city: int
    home_lat: float
    home_lon: float


def make_transaction(
    account_id: str,
    home_lat: float,
    home_lon: float,
    amount: float,
    merchant: Merchant,
    event_ms: int,
    produced_ms: int,
) -> dict:
    merchant_id, category, m_lat, m_lon = merchant
    return {
        "transaction_id": str(uuid.uuid4()),
        "account_id": account_id,
        "amount": Decimal(f"{amount:.2f}"),
        "merchant_id": merchant_id,
        "merchant_category": category,
        "home_lat": home_lat,
        "home_lon": home_lon,
        "merchant_lat": m_lat,
        "merchant_lon": m_lon,
        "event_time": from_ms(event_ms),
        "produced_at": from_ms(produced_ms),
    }


class World:
    """Comptes synthétiques + commerçants à position fixe, répartis par ville."""

    def __init__(self, n_accounts: int, n_merchants: int = 5000, seed: int = 42):
        self.rng = random.Random(seed)
        np_rng = np.random.default_rng(seed)
        self.weights = [c[3] for c in CITIES]
        self.n_accounts = n_accounts

        self.by_city: list[list[Merchant]] = [[] for _ in CITIES]
        for i in range(n_merchants):
            ci = i if i < len(CITIES) else self.rng.choices(range(len(CITIES)), self.weights)[0]
            _, clat, clon, _ = CITIES[ci]
            self.by_city[ci].append(
                (
                    f"m-{i:05d}",
                    self.rng.choice(CATEGORIES),
                    clat + self.rng.gauss(0, 0.04),
                    clon + self.rng.gauss(0, 0.05),
                )
            )

        city_arr = np_rng.choice(len(CITIES), size=n_accounts, p=self.weights)
        centers_lat = np.array([c[1] for c in CITIES])
        centers_lon = np.array([c[2] for c in CITIES])

        self.city_idx: list[int] = city_arr.tolist()
        self.home_lat: list[float] = (centers_lat[city_arr] + np_rng.normal(0, 0.04, n_accounts)).tolist()
        self.home_lon: list[float] = (centers_lon[city_arr] + np_rng.normal(0, 0.05, n_accounts)).tolist()
        self.mu: list[float] = np_rng.normal(math.log(40), 0.4, n_accounts).tolist()
        self.sigma: list[float] = np_rng.uniform(0.3, 0.6, n_accounts).tolist()
        self.account_ids: list[str] = [hash_account_id(f"acct-{i}") for i in range(n_accounts)]

    def random_merchant(self, city: int) -> Merchant:
        return self.rng.choice(self.by_city[city])

    def new_victim(self) -> Account:
        """Compte neuf, dédié à une instance de fraude."""
        ci = self.rng.choices(range(len(CITIES)), self.weights)[0]
        _, clat, clon, _ = CITIES[ci]
        return Account(
            account_id=hash_account_id(f"fraud-{uuid.uuid4()}"),
            city=ci,
            home_lat=clat + self.rng.gauss(0, 0.04),
            home_lon=clon + self.rng.gauss(0, 0.05),
        )

    def normal_transaction(self) -> dict:
        i = self.rng.randrange(self.n_accounts)
        merchant = self.rng.choice(self.by_city[self.city_idx[i]])
        amount = min(max(self.rng.lognormvariate(self.mu[i], self.sigma[i]), 1.0), 5000.0)
        produced = int(time.time() * 1000)
        event = produced - self.rng.randrange(0, 300)
        return make_transaction(
            self.account_ids[i], self.home_lat[i], self.home_lon[i], amount, merchant, event, produced
        )