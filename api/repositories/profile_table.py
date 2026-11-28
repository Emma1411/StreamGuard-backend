import asyncio

from aiokafka import AIOKafkaConsumer, TopicPartition
from confluent_kafka.serialization import MessageField, SerializationContext

from core.config.settings import get_settings
from core.config.topics import TOPIC_PROFILE
from core.models.profile import Profile
from core.repositories.schema_registry import build_deserializer
from core.utils.logging import get_logger

log = get_logger("api.profiles")


class ProfileTable:
    """
    Pattern « table » : relit `account.profile` (compacté) depuis le début à chaque
    démarrage, puis suit les mises à jour. Pas de groupe, aucun commit.
    """

    def __init__(self) -> None:
        self._profiles: dict[str, dict] = {}
        self._deserializer = build_deserializer("profile")
        self._ctx = SerializationContext(TOPIC_PROFILE, MessageField.VALUE)
        self.ready = False
        self.running = False

    @property
    def size(self) -> int:
        return len(self._profiles)

    def get(self, account_id: str) -> dict | None:
        return self._profiles.get(account_id)

    def _apply(self, msg) -> None:
        key = msg.key.decode("utf-8") if msg.key else None
        if msg.value is None:  # tombstone
            if key:
                self._profiles.pop(key, None)
            return
        profile = Profile.model_validate(self._deserializer(msg.value, self._ctx))
        self._profiles[profile.account_id] = profile.model_dump(mode="json")

    async def run(self) -> None:
        while True:
            consumer = AIOKafkaConsumer(
                bootstrap_servers=get_settings().kafka_bootstrap_servers,
                group_id=None,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                isolation_level="read_committed",
            )
            try:
                await consumer.start()
                await consumer.topics()  # force le chargement des métadonnées
                partitions = consumer.partitions_for_topic(TOPIC_PROFILE)
                if not partitions:
                    raise RuntimeError(f"topic {TOPIC_PROFILE} introuvable")

                tps = [TopicPartition(TOPIC_PROFILE, p) for p in sorted(partitions)]
                consumer.assign(tps)
                await consumer.seek_to_beginning(*tps)
                end_offsets = await consumer.end_offsets(tps)

                self._profiles.clear()
                self.ready = False
                self.running = True
                log.info("chargement de la table %s ...", TOPIC_PROFILE)

                while True:
                    batches = await consumer.getmany(timeout_ms=500, max_records=1000)
                    for msgs in batches.values():
                        for msg in msgs:
                            try:
                                self._apply(msg)
                            except Exception as exc:  # noqa: BLE001
                                log.error("profil illisible (offset=%s) : %s", msg.offset, exc)

                    if not self.ready:
                        caught_up = True
                        for tp in tps:
                            if await consumer.position(tp) < end_offsets[tp]:
                                caught_up = False
                                break
                        if caught_up:
                            self.ready = True
                            log.info("table prête : %d comptes", self.size)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                log.error("table de profils : %s (nouvel essai dans 3 s)", exc)
            finally:
                self.running = False
                try:
                    await consumer.stop()
                except Exception:  # noqa: BLE001
                    pass
            await asyncio.sleep(3)