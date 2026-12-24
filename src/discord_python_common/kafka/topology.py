from collections.abc import Set as AbstractSet
from types import MappingProxyType

from discord_python_common.kafka.config import KafkaTopicBinding, KafkaTopologyConfig
from discord_python_common.kafka.exception import UnknownKafkaTopicException
from discord_python_common.kafka.metadata import KafkaMetadataSnapshot
from discord_python_common.kafka.validator import KafkaTopologyValidator


class KafkaTopology:
    __slots__ = ("_config", "_logical", "_physical")

    def __init__(
        self, config: KafkaTopologyConfig, *, required: AbstractSet[str]
    ) -> None:
        KafkaTopologyValidator.validate(config, required=required)

        self._config = config
        self._logical = MappingProxyType(
            {binding.logical_name: binding for binding in config.bindings}
        )
        self._physical = MappingProxyType(
            {binding.physical_name: binding for binding in config.bindings}
        )

    @property
    def cluster_id(self) -> str:
        return self._config.cluster_id

    def by_logical(self, name: str) -> KafkaTopicBinding:
        try:
            return self._logical[name]
        except KeyError:
            raise UnknownKafkaTopicException(name) from None

    def by_physical(self, name: str) -> KafkaTopicBinding:
        try:
            return self._physical[name]
        except KeyError:
            raise UnknownKafkaTopicException(name) from None

    def verify(self, snapshot: KafkaMetadataSnapshot) -> None:
        KafkaTopologyValidator.validate_identity(self._config, snapshot)
