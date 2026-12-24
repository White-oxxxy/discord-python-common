from abc import ABC, abstractmethod
from dataclasses import dataclass


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class KafkaTopologyException(Exception, ABC):
    @property
    @abstractmethod
    def message(self) -> str: ...

    def __str__(self) -> str:
        return self.message


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidKafkaTopologyException(KafkaTopologyException):
    reason: str

    @property
    def message(self) -> str:
        return f"Invalid Kafka topology: {self.reason}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class UnknownKafkaTopicException(KafkaTopologyException):
    name: str

    @property
    def message(self) -> str:
        return f"Unknown Kafka topic: {self.name}"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class KafkaIdentityMismatchException(KafkaTopologyException):
    reason: str

    @property
    def message(self) -> str:
        return f"Kafka identity mismatch: {self.reason}"
