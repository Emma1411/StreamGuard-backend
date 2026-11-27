from dataclasses import dataclass
from math import sqrt


@dataclass
class Welford:
    """Moyenne et variance incrémentales (algorithme de Welford)."""

    n: int = 0
    mean: float = 0.0
    m2: float = 0.0

    def update(self, x: float) -> None:
        self.n += 1
        delta = x - self.mean
        self.mean += delta / self.n
        self.m2 += delta * (x - self.mean)

    @property
    def variance(self) -> float:
        return self.m2 / (self.n - 1) if self.n > 1 else 0.0

    @property
    def std(self) -> float:
        return sqrt(self.variance)

    def to_dict(self) -> dict:
        return {"n": self.n, "mean": self.mean, "m2": self.m2}

    @classmethod
    def from_dict(cls, d: dict) -> "Welford":
        return cls(n=d["n"], mean=d["mean"], m2=d["m2"])