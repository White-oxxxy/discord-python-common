import pytest

from discord_python_common.kafka import (
    KafkaIdentityMismatchException,
    topic_id_from_bits,
)


@pytest.mark.parametrize(
    ("high", "low", "expected"),
    [
        (123, 456, "AAAAAAAAAHsAAAAAAAAByA"),
        (-1, -1, "_____________________w"),
        (-(2**63), 1, "gAAAAAAAAAAAAAAAAAAAAQ"),
    ],
)
def test_topic_id_from_signed_halves(high: int, low: int, expected: str) -> None:
    assert topic_id_from_bits(high, low) == expected


@pytest.mark.parametrize(
    ("high", "low"), [(0, 0), (False, 1), (2**63, 1), (0, -(2**63) - 1)]
)
def test_unusable_topic_id(high: int, low: int) -> None:
    with pytest.raises(KafkaIdentityMismatchException):
        topic_id_from_bits(high, low)
