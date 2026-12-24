from dataclasses import dataclass


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaTopicBinding:
    logical_name: str
    physical_name: str
    topic_id: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaTopologyConfig:
    cluster_id: str
    bindings: tuple[KafkaTopicBinding, ...]
