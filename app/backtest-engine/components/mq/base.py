"""Abstract base classes for queue abstraction.

Provides a unified interface for message queue consumers and producers,
allowing the backtest engine to swap between Kafka and Redis Stream
backends without changing application logic.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Optional


@dataclass
class Message:
    """Represents a single message consumed from or produced to a queue.

    Attributes:
        topic: The topic/stream name the message belongs to.
        key: Optional partitioning key for the message.
        value: The raw bytes payload of the message.
        offset: Kafka offset or Redis stream entry ID.
        partition: Kafka partition number (not used for Redis).
        _raw: The original underlying message object, retained for
              backend-specific operations like acknowledgement.
    """

    topic: str
    key: Optional[str]
    value: bytes
    offset: Optional[int] = None
    partition: Optional[int] = None
    _raw: Any = field(default=None, repr=False)


class QueueConsumer(ABC):
    """Abstract base class for message queue consumers.

    Implementations must provide poll/ack/close semantics suitable
    for at-least-once delivery with manual acknowledgement.
    """

    @abstractmethod
    def poll(self, topics: list[str], timeout: float = 1.0) -> Optional[Message]:
        """Poll for a single message from the given topics.

        Args:
            topics: List of topic/stream names to read from.
            timeout: Maximum seconds to block waiting for a message.

        Returns:
            A Message if one is available within the timeout, else None.
        """
        ...

    @abstractmethod
    def ack(self, msg: Message) -> None:
        """Acknowledge successful processing of a message.

        Args:
            msg: The message to acknowledge.
        """
        ...

    @abstractmethod
    def close(self) -> None:
        """Release all resources held by this consumer."""
        ...


class QueueProducer(ABC):
    """Abstract base class for message queue producers."""

    @abstractmethod
    def publish(self, topic: str, payload: bytes, key: Optional[str] = None) -> None:
        """Publish a message to the specified topic.

        Args:
            topic: The target topic/stream name.
            payload: Raw bytes to send as the message value.
            key: Optional partitioning key.
        """
        ...

    @abstractmethod
    def close(self) -> None:
        """Flush pending messages and release resources."""
        ...
