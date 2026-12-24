from base64 import urlsafe_b64encode
from dataclasses import dataclass

from discord_python_common.kafka.exception import KafkaIdentityMismatchException


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaTopicMetadata:
    physical_name: str
    topic_id: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaMetadataSnapshot:
    cluster_id: str
    topics: tuple[KafkaTopicMetadata, ...]


def topic_id_from_bits(most_significant: int, least_significant: int) -> str:
    if type(most_significant) is not int or type(least_significant) is not int:
        raise KafkaIdentityMismatchException("invalid topic ID components")

    if most_significant == least_significant == 0:
        raise KafkaIdentityMismatchException("zero topic ID")

    try:
        raw = most_significant.to_bytes(8, "big", signed=True)
        raw += least_significant.to_bytes(8, "big", signed=True)
    except OverflowError:
        raise KafkaIdentityMismatchException(
            "topic ID component out of range"
        ) from None

    return urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")
