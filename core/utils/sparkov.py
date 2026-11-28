import csv
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

DEFAULT_COLUMNS = {
    "transaction_id": "trans_num",
    "account": "cc_num",
    "merchant": "merchant",
    "category": "category",
    "amount": "amt",
    "home_lat": "lat",
    "home_lon": "long",
    "merchant_lat": "merch_lat",
    "merchant_lon": "merch_long",
    "unix_time": "unix_time",
    "is_fraud": "is_fraud",
}

# Dans fraudTrain.csv, `unix_time` est décalé de 7 ans par rapport à cette colonne : on la préfère.
DATETIME_COLUMN = "trans_date_trans_time"


@dataclass(frozen=True)
class SparkovRow:
    transaction_id: str
    account_raw: str
    merchant: str
    category: str
    amount: float
    home_lat: float
    home_lon: float
    merchant_lat: float
    merchant_lon: float
    event_ms: int
    is_fraud: bool


class SparkovReader:
    """
    Lit le CSV en n'extrayant QUE les colonnes nécessaires : nom, adresse, date de
    naissance, emploi, etc. ne sont jamais lus ni conservés.
    """

    def __init__(self, path: str | Path, overrides: dict[str, str] | None = None):
        self.path = Path(path)
        self.skipped = 0
        overrides = overrides or {}
        wanted = {**DEFAULT_COLUMNS, **overrides}

        with self.path.open(encoding="utf-8", newline="") as f:
            header = next(csv.reader(f))

        self._use_datetime = DATETIME_COLUMN in header and "unix_time" not in overrides
        if self._use_datetime:
            wanted.pop("unix_time")

        missing = [f"{k}={v}" for k, v in wanted.items() if v not in header]
        if missing:
            raise SystemExit(
                f"colonnes introuvables : {missing}\nEn-tête du fichier : {header}\n"
                "Corrige avec --col clé=nom_de_colonne (clés : " + ", ".join(DEFAULT_COLUMNS) + ")"
            )
        self._idx = {k: header.index(v) for k, v in wanted.items()}
        if self._use_datetime:
            self._idx["datetime"] = header.index(DATETIME_COLUMN)

    def _event_ms(self, r: list[str]) -> int:
        if self._use_datetime:
            dt = datetime.fromisoformat(r[self._idx["datetime"]]).replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
        return int(float(r[self._idx["unix_time"]])) * 1000

    def rows(self, skip: int = 0, limit: int = 0) -> Iterator[SparkovRow]:
        i = self._idx
        with self.path.open(encoding="utf-8", newline="") as f:
            reader = csv.reader(f)
            next(reader)
            produced = 0
            for line_no, r in enumerate(reader):
                if line_no < skip:
                    continue
                try:
                    yield SparkovRow(
                        transaction_id=r[i["transaction_id"]],
                        account_raw=r[i["account"]],
                        merchant=r[i["merchant"]],
                        category=r[i["category"]],
                        amount=float(r[i["amount"]]),
                        home_lat=float(r[i["home_lat"]]),
                        home_lon=float(r[i["home_lon"]]),
                        merchant_lat=float(r[i["merchant_lat"]]),
                        merchant_lon=float(r[i["merchant_lon"]]),
                        event_ms=self._event_ms(r),
                        is_fraud=r[i["is_fraud"]].strip() in ("1", "1.0", "True", "true"),
                    )
                except (ValueError, IndexError):
                    self.skipped += 1
                    continue
                produced += 1
                if limit and produced >= limit:
                    return