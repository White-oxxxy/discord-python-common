from dataclasses import replace
from types import MappingProxyType

import pytest

from discord_python_common.kafka import (
    InvalidKafkaTopologyException,
    KafkaIdentityMismatchException,
    KafkaMetadataSnapshot,
    KafkaTopicBinding,
    KafkaTopicMetadata,
    KafkaTopology,
    KafkaTopologyConfig,
    UnknownKafkaTopicException,
)

_DIRECTORY = KafkaTopicBinding(
    logical_name="discord.collector.directory.v1",
    physical_name="discord.collector.directory.v1",
    topic_id="fYFXjbGmT32TyW2oM-SmNw",
)
_COVERAGE = KafkaTopicBinding(
    logical_name="discord.collector.coverage.v1",
    physical_name="discord.collector.coverage.v1.g2",
    topic_id="9cJdhEzRRmSQnnW14zew1Q",
)
_CONFIG = KafkaTopologyConfig(
    cluster_id="MkU3OEVBNTcwNTJENDM2Qk", bindings=(_DIRECTORY, _COVERAGE)
)
_REQUIRED = frozenset({_DIRECTORY.logical_name, _COVERAGE.logical_name})
_FIRST = KafkaTopicMetadata(
    physical_name=_DIRECTORY.physical_name, topic_id=_DIRECTORY.topic_id
)
_SECOND = KafkaTopicMetadata(
    physical_name=_COVERAGE.physical_name, topic_id=_COVERAGE.topic_id
)
_SNAPSHOT = KafkaMetadataSnapshot(
    cluster_id=_CONFIG.cluster_id, topics=(_SECOND, _FIRST)
)


def test_both_directions_resolve_the_same_binding() -> None:
    topology = KafkaTopology(_CONFIG, required=_REQUIRED)
    assert topology.cluster_id == _CONFIG.cluster_id

    for binding in _CONFIG.bindings:
        assert topology.by_logical(binding.logical_name) is binding
        assert topology.by_physical(binding.physical_name) is binding

    topology.verify(_SNAPSHOT)


def test_lookup_does_not_fall_back_to_the_other_direction() -> None:
    topology = KafkaTopology(_CONFIG, required=_REQUIRED)

    with pytest.raises(UnknownKafkaTopicException, match="Unknown Kafka topic"):
        topology.by_logical(_COVERAGE.physical_name)

    with pytest.raises(UnknownKafkaTopicException):
        topology.by_physical(_COVERAGE.logical_name)


@pytest.mark.parametrize(
    "duplicate",
    [
        replace(_COVERAGE, logical_name=_DIRECTORY.logical_name),
        replace(_COVERAGE, physical_name=_DIRECTORY.physical_name),
        replace(_COVERAGE, topic_id=_DIRECTORY.topic_id),
    ],
)
def test_duplicate_binding(duplicate: KafkaTopicBinding) -> None:
    config = replace(_CONFIG, bindings=(_DIRECTORY, duplicate))

    with pytest.raises(InvalidKafkaTopologyException, match="duplicate"):
        KafkaTopology(config, required=_REQUIRED)


@pytest.mark.parametrize(
    "config",
    [
        replace(_CONFIG, cluster_id=""),
        replace(_CONFIG, cluster_id=" x"),
        replace(_CONFIG, bindings=()),
        replace(_CONFIG, bindings=(_DIRECTORY,)),
    ],
)
def test_bad_configuration(config: KafkaTopologyConfig) -> None:
    with pytest.raises(InvalidKafkaTopologyException):
        KafkaTopology(config, required=_REQUIRED)


def test_unexpected_binding() -> None:
    with pytest.raises(InvalidKafkaTopologyException, match="required routes"):
        KafkaTopology(_CONFIG, required={_DIRECTORY.logical_name})


@pytest.mark.parametrize("name", ["", ".", "..", "a/b", "a ", "я", "a" * 250])
def test_invalid_topic_name(name: str) -> None:
    binding = replace(_COVERAGE, physical_name=name)
    with pytest.raises(InvalidKafkaTopologyException, match="topic name"):
        KafkaTopology(
            replace(_CONFIG, bindings=(_DIRECTORY, binding)), required=_REQUIRED
        )


@pytest.mark.parametrize(
    "topic_id",
    ["", "A" * 22, "A" * 21, "A" * 21 + "B", "A" * 21 + "Q==", "/" * 21 + "w"],
)
def test_noncanonical_topic_id(topic_id: str) -> None:
    binding = replace(_COVERAGE, topic_id=topic_id)
    with pytest.raises(InvalidKafkaTopologyException, match="topic ID"):
        KafkaTopology(
            replace(_CONFIG, bindings=(_DIRECTORY, binding)), required=_REQUIRED
        )


@pytest.mark.parametrize(
    "snapshot",
    [
        replace(_SNAPSHOT, cluster_id="MkU3OEVBNTcwNTJENDM2Qg"),
        replace(_SNAPSHOT, topics=(_FIRST,)),
        replace(_SNAPSHOT, topics=(_FIRST, _FIRST)),
        replace(_SNAPSHOT, topics=(_FIRST, replace(_SECOND, physical_name="other"))),
        replace(_SNAPSHOT, topics=(_FIRST, replace(_SECOND, topic_id=_FIRST.topic_id))),
        replace(_SNAPSHOT, topics=(_FIRST, replace(_SECOND, topic_id="A" * 22))),
        replace(_SNAPSHOT, topics=(_FIRST, replace(_SECOND, topic_id="A" * 21 + "Q"))),
        replace(
            _SNAPSHOT, topics=(_FIRST, _SECOND, replace(_SECOND, physical_name="other"))
        ),
    ],
)
def test_metadata_mismatch_does_not_replace_expected_binding(
    snapshot: KafkaMetadataSnapshot,
) -> None:
    topology = KafkaTopology(_CONFIG, required=_REQUIRED)

    with pytest.raises(KafkaIdentityMismatchException, match="Kafka identity mismatch"):
        topology.verify(snapshot)

    assert topology.by_physical(_COVERAGE.physical_name) is _COVERAGE
    topology.verify(_SNAPSHOT)


def test_indexes_are_read_only() -> None:
    topology = KafkaTopology(_CONFIG, required=_REQUIRED)

    assert isinstance(topology._logical, MappingProxyType)
    assert isinstance(topology._physical, MappingProxyType)
