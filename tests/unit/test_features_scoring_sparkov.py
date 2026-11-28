import json
import math

import pytest

from core.utils.features import SPARKOV_CATEGORIES, compute_features, feature_names
from core.utils.sparkov import SparkovReader, SparkovRow
from detector.models.tx_view import TxView
from detector.services.scoring_service import ScoringService
from core.utils.stats import Welford


def feats(**kw):
    args = dict(amount=100.0, n=10, mean=50.0, std=20.0, event_ms=6 * 3_600_000,
                home_lat=45.5, home_lon=-73.5, merchant_lat=45.5, merchant_lon=-73.5,
                category="grocery_pos", categories=SPARKOV_CATEGORIES)
    args.update(kw)
    return compute_features(**args)


def test_feature_vector_matches_names_and_one_hot():
    row = feats()
    names = feature_names(SPARKOV_CATEGORIES)
    assert len(row) == len(names)
    assert row[names.index("cat_grocery_pos")] == 1.0
    assert sum(row[names.index(f"cat_{c}")] for c in SPARKOV_CATEGORIES) == 1.0


def test_feature_edge_cases():
    names = feature_names(SPARKOV_CATEGORIES)
    assert feats(n=2)[names.index("z_amount")] == 0.0                 # profil trop court
    assert abs(feats(amount=1e9)[names.index("z_amount")]) <= 50.0     # borné
    assert feats()[names.index("hour_sin")] == pytest.approx(math.sin(2 * math.pi * 6 / 24))
    assert feats(category="inconnue")[len(names) - len(SPARKOV_CATEGORIES):] == [0.0] * len(SPARKOV_CATEGORIES)


def write_model(path, intercept, threshold=0.5):
    cats = ["a", "b"]
    n = len(feature_names(cats))
    path.write_text(json.dumps({"categories": cats, "coef": [0.0] * n, "intercept": intercept,
                                "scaler_mean": [0.0] * n, "scaler_scale": [1.0] * n, "threshold": threshold}))
    return ScoringService(path)


def tx():
    return TxView("t", "a", 10.0, "a", 45.5, -73.5, 45.5, -73.5, 0, 0)


def test_scoring_is_a_sigmoid_and_never_overflows(tmp_path):
    assert write_model(tmp_path / "m.json", 0.0).score(tx(), Welford()) == pytest.approx(0.5)
    assert write_model(tmp_path / "m.json", 1000.0).score(tx(), Welford()) == pytest.approx(1.0)
    assert write_model(tmp_path / "m.json", -1000.0).score(tx(), Welford()) == pytest.approx(0.0)


CSV = ("trans_num,cc_num,merchant,category,amt,first,last,street,dob,lat,long,merch_lat,merch_long,unix_time,is_fraud\n"
       "t1,111,shop,grocery_pos,12.5,Ada,Lovelace,1 Rue X,1990-01-01,45.5,-73.5,45.6,-73.6,1700000000,0\n"
       "t2,222,shop,travel,900,Bob,Smith,2 Rue Y,1985-05-05,46.8,-71.2,46.9,-71.3,1700000100,1\n"
       "bad,333,shop,travel,notanumber,X,Y,Z,D,0,0,0,0,1700000200,0\n")


def test_sparkov_reader_never_exposes_personal_fields(tmp_path):
    path = tmp_path / "fraud.csv"
    path.write_text(CSV, encoding="utf-8")
    reader = SparkovReader(path)
    rows = list(reader.rows())

    assert [r.transaction_id for r in rows] == ["t1", "t2"]
    assert rows[1].is_fraud and not rows[0].is_fraud
    assert reader.skipped == 1
    assert not {"first", "last", "street", "dob"} & set(SparkovRow.__dataclass_fields__)
    assert [r.transaction_id for r in SparkovReader(path).rows(skip=1, limit=1)] == ["t2"]


def test_sparkov_reader_reports_missing_columns(tmp_path):
    path = tmp_path / "x.csv"
    path.write_text("a,b\n1,2\n", encoding="utf-8")
    with pytest.raises(SystemExit):
        SparkovReader(path)