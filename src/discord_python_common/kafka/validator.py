import re
from collections.abc import Set as AbstractSet

from discord_python_common.kafka.config import KafkaTopologyConfig
from discord_python_common.kafka.exception import (
    InvalidKafkaTopologyException,
    KafkaIdentityMismatchException,
)
from discord_python_common.kafka.metadata import KafkaMetadataSnapshot

_TOPIC_NAME = re.compile(r"[a-zA-Z0-9._-]{1,249}")
_TOPIC_ID = re.compile(r"[a-zA-Z0-9_-]{21}[AQgw]")


class KafkaTopologyValidator:
    @staticmethod
    def validate(config: KafkaTopologyConfig, *, required: AbstractSet[str]) -> None:
        if not config.cluster_id or any(char.isspace() for char in config.cluster_id):
            raise InvalidKafkaTopologyException("invalid cluster ID")

        if not isinstance(config.bindings, tuple) or not config.bindings:
            raise InvalidKafkaTopologyException("expected a nonempty tuple of bindings")

        logical: set[str] = set()
        physical: set[str] = set()
        identities: set[str] = set()

        for binding in config.bindings:
            for name in (binding.logical_name, binding.physical_name):
                if name in (".", "..") or not _TOPIC_NAME.fullmatch(name):
                    raise InvalidKafkaTopologyException("invalid topic name")

            if (
                not _TOPIC_ID.fullmatch(binding.topic_id)
                or binding.topic_id == "A" * 22
            ):
                raise InvalidKafkaTopologyException("invalid topic ID")

            if binding.logical_name in logical:
                raise InvalidKafkaTopologyException("duplicate logical name")

            if binding.physical_name in physical:
                raise InvalidKafkaTopologyException("duplicate physical name")

            if binding.topic_id in identities:
                raise InvalidKafkaTopologyException("duplicate topic ID")

            logical.add(binding.logical_name)
            physical.add(binding.physical_name)
            identities.add(binding.topic_id)

        if logical != required:
            raise InvalidKafkaTopologyException("bindings differ from required routes")

    @staticmethod
    def validate_identity(
        config: KafkaTopologyConfig, snapshot: KafkaMetadataSnapshot
    ) -> None:
        if snapshot.cluster_id != config.cluster_id:
            raise KafkaIdentityMismatchException("unexpected cluster")

        actual = {topic.physical_name: topic.topic_id for topic in snapshot.topics}

        if len(actual) != len(snapshot.topics):
            raise KafkaIdentityMismatchException("duplicate topic metadata")

        if len(actual) != len(config.bindings):
            raise KafkaIdentityMismatchException("unexpected set of topics")

        for binding in config.bindings:
            if actual.get(binding.physical_name) != binding.topic_id:
                raise KafkaIdentityMismatchException(binding.physical_name)
