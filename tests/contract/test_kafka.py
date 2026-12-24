import tomllib
from dataclasses import FrozenInstanceError, fields

import pytest

from discord_python_common.kafka import (
    KafkaTopicBinding,
    KafkaTopology,
    KafkaTopologyConfig,
)


def test_process_config_and_immutable_binding() -> None:
    section = tomllib.loads("""
        [kafka.topology]
        cluster_id = "cluster"

        [[kafka.topology.bindings]]
        logical_name = "discord.collector.directory.v1"
        physical_name = "discord.collector.directory.v1.g2"
        topic_id = "fYFXjbGmT32TyW2oM-SmNw"
    """)["kafka"]["topology"]

    config = KafkaTopologyConfig(
        cluster_id=section["cluster_id"],
        bindings=tuple(KafkaTopicBinding(**item) for item in section["bindings"]),
    )
    name = "discord.collector.directory.v1"
    topology = KafkaTopology(config, required={name})
    binding = topology.by_logical(name)

    assert binding.physical_name == f"{name}.g2"
    assert tuple(field.name for field in fields(binding)) == (
        "logical_name",
        "physical_name",
        "topic_id",
    )

    for target, attribute, error in (
        (binding, "topic_id", FrozenInstanceError),
        (topology, "cluster_id", AttributeError),
    ):
        with pytest.raises(error):
            setattr(target, attribute, "changed")
