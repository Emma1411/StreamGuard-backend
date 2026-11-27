from functools import lru_cache

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer

from core.config.settings import get_settings
from core.config.topics import TOPIC_ALERTS, TOPIC_PROFILE, TOPIC_RAW, TOPIC_VALID
from core.utils.logging import get_logger

log = get_logger("schema_registry")

# sujet (TopicNameStrategy: "<topic>-value") -> fichier de schéma
SUBJECTS = {
    f"{TOPIC_RAW}-value": "transaction",
    f"{TOPIC_VALID}-value": "transaction",
    f"{TOPIC_ALERTS}-value": "alert",
    f"{TOPIC_PROFILE}-value": "profile",
}


@lru_cache
def get_client() -> SchemaRegistryClient:
    return SchemaRegistryClient({"url": get_settings().schema_registry_url})


def load_schema(name: str) -> str:
    path = get_settings().schemas_dir / f"{name}.avsc"
    return path.read_text(encoding="utf-8")


def build_serializer(schema_name: str) -> AvroSerializer:
    return AvroSerializer(
        get_client(),
        load_schema(schema_name),
        lambda obj, ctx: obj,  # on passe des dict (ou model_dump())
    )


def build_deserializer(schema_name: str) -> AvroDeserializer:
    return AvroDeserializer(
        get_client(),
        load_schema(schema_name),
        lambda d, ctx: d,
    )


def register_all() -> None:
    """Enregistre les schémas et impose la compatibilité BACKWARD."""
    client = get_client()
    for subject, schema_name in SUBJECTS.items():
        client.set_compatibility(subject_name=subject, level="BACKWARD")
        schema_id = client.register_schema(subject, Schema(load_schema(schema_name), "AVRO"))
        log.info("sujet=%s schéma=%s id=%s compat=BACKWARD", subject, schema_name, schema_id)


if __name__ == "__main__":
    register_all()