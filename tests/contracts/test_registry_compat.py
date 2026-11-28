import json
import uuid

import pytest
from confluent_kafka.schema_registry import Schema

from core.repositories.schema_registry import get_client, load_schema

pytestmark = pytest.mark.integration


def test_backward_compatibility_enforced_by_registry():
    client = get_client()
    subject = f"ci-compat-{uuid.uuid4().hex[:8]}-value"
    try:
        client.set_compatibility(subject_name=subject, level="BACKWARD")
        client.register_schema(subject, Schema(load_schema("transaction"), "AVRO"))

        assert client.test_compatibility(subject, Schema(load_schema("transaction.v2"), "AVRO")) is True

        breaking = json.loads(load_schema("transaction"))
        breaking["fields"].append({"name": "required_extra", "type": "string"})
        assert client.test_compatibility(subject, Schema(json.dumps(breaking), "AVRO")) is False
    finally:
        client.delete_subject(subject)
        client.delete_subject(subject, permanent=True)