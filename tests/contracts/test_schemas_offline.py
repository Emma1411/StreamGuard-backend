import json

import fastavro
import pytest

from core.config.settings import get_settings
from core.models.alert import Alert
from core.models.enums import Rule
from core.models.profile import Profile
from core.models.transaction import Transaction
from core.repositories.schema_registry import SUBJECTS

SCHEMAS = get_settings().schemas_dir


def load(name):
    return json.loads((SCHEMAS / f"{name}.avsc").read_text(encoding="utf-8"))


@pytest.mark.parametrize("path", sorted(SCHEMAS.glob("*.avsc")), ids=lambda p: p.name)
def test_every_schema_parses(path):
    fastavro.parse_schema(json.loads(path.read_text(encoding="utf-8")))


def test_alert_enum_matches_rule_enum():
    rule_field = next(f for f in load("alert")["fields"] if f["name"] == "rule")
    assert set(rule_field["type"]["symbols"]) == {r.value for r in Rule}


@pytest.mark.parametrize("schema,model", [("transaction", Transaction), ("alert", Alert), ("profile", Profile)])
def test_pydantic_models_match_avro_fields(schema, model):
    assert {f["name"] for f in load(schema)["fields"]} == set(model.model_fields)


def test_v2_only_adds_nullable_fields_with_default():
    v1 = {f["name"]: f for f in load("transaction")["fields"]}
    v2 = {f["name"]: f for f in load("transaction.v2")["fields"]}
    assert set(v1) < set(v2)
    for name in set(v2) - set(v1):
        assert v2[name]["default"] is None and v2[name]["type"][0] == "null"


def test_every_subject_has_a_schema_file():
    for schema_name in SUBJECTS.values():
        assert (SCHEMAS / f"{schema_name}.avsc").exists()