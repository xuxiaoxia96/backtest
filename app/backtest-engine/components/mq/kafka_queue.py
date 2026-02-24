"""Kafka-backed implementations of QueueConsumer and QueueProducer.

Uses the confluent-kafka Python client with manual offset commits
for at-least-once delivery semantics.
"""

import logging
from typing import Optional

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from .base import Message, QueueConsumer, QueueProducer

logger = logging.getLogger(__name__)


class KafkaConsumer(QueueConsumer):
    """Consume messages from Kafka topics with manual commit.

    Args:
        brokers: Comma-separated Kafka broker addresses (e.g. "host1:9092,host2:9092").
        group_id: Consumer group identifier for coordinated consumption.
    """

    def __init__(self, brokers: str, group_id: str) -> None:
        self._brokers = brokers
        self._group_id = group_id
        self._subscribed_topics: list[str] = []

        self._consumer = Consumer({
            "bootstrap.servers": brokers,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 30000,
            "max.poll.interval.ms": 300000,
        })
        logger.info(
            "KafkaConsumer created: brokers=%s, group_id=%s",
            brokers,
            group_id,
        )

    def poll(self, topics: list[str], timeout: float = 1.0) -> Optional[Message]:
        """Poll Kafka for a single message.

        If the requested topics differ from the current subscription,
        the consumer will re-subscribe automatically.

        Args:
            topics: List of Kafka topic names to consume from.
            timeout: Maximum seconds to block waiting for a message.

        Returns:
            A wrapped Message on success, or None if no message was
            available within the timeout or an error occurred.
        """
        if sorted(topics) != sorted(self._subscribed_topics):
            self._consumer.subscribe(topics)
            self._subscribed_topics = list(topics)
            logger.info("KafkaConsumer subscribed to topics: %s", topics)

        raw_msg = self._consumer.poll(timeout=timeout)

        if raw_msg is None:
            return None

        err = raw_msg.error()
        if err is not None:
            if err.code() == KafkaError._PARTITION_EOF:
                logger.debug(
                    "Reached end of partition: topic=%s partition=%d offset=%d",
                    raw_msg.topic(),
                    raw_msg.partition(),
                    raw_msg.offset(),
                )
                return None
            logger.error("Kafka consumer error: %s", err)
            raise KafkaException(err)

        key_bytes = raw_msg.key()
        key_str = key_bytes.decode("utf-8") if key_bytes else None

        return Message(
            topic=raw_msg.topic(),
            key=key_str,
            value=raw_msg.value(),
            offset=raw_msg.offset(),
            partition=raw_msg.partition(),
            _raw=raw_msg,
        )

    def ack(self, msg: Message) -> None:
        """Commit the offset of the processed message.

        Uses synchronous commit to guarantee the offset is persisted
        before returning.

        Args:
            msg: The message whose offset should be committed.
        """
        if msg._raw is None:
            logger.warning("Cannot ack message without raw Kafka message reference")
            return

        try:
            self._consumer.commit(message=msg._raw, asynchronous=False)
            logger.debug(
                "Committed offset: topic=%s partition=%s offset=%s",
                msg.topic,
                msg.partition,
                msg.offset,
            )
        except KafkaException as exc:
            logger.error("Failed to commit offset: %s", exc)
            raise

    def close(self) -> None:
        """Close the Kafka consumer, leaving the consumer group cleanly."""
        logger.info("Closing KafkaConsumer")
        try:
            self._consumer.close()
        except Exception as exc:
            logger.error("Error closing KafkaConsumer: %s", exc)


class KafkaProducer(QueueProducer):
    """Produce messages to Kafka topics.

    Args:
        brokers: Comma-separated Kafka broker addresses.
    """

    def __init__(self, brokers: str) -> None:
        self._brokers = brokers
        self._producer = Producer({
            "bootstrap.servers": brokers,
            "acks": "all",
            "retries": 3,
            "linger.ms": 5,
        })
        logger.info("KafkaProducer created: brokers=%s", brokers)

    @staticmethod
    def _delivery_callback(err, raw_msg) -> None:
        """Callback invoked on message delivery success or failure."""
        if err is not None:
            logger.error(
                "Kafka delivery failed: topic=%s err=%s",
                raw_msg.topic(),
                err,
            )
        else:
            logger.debug(
                "Kafka delivery succeeded: topic=%s partition=%d offset=%d",
                raw_msg.topic(),
                raw_msg.partition(),
                raw_msg.offset(),
            )

    def publish(self, topic: str, payload: bytes, key: Optional[str] = None) -> None:
        """Produce a message to the specified Kafka topic.

        The call blocks until the message is flushed to the broker
        to ensure reliable delivery.

        Args:
            topic: Target Kafka topic.
            payload: Message value as raw bytes.
            key: Optional partitioning key (will be UTF-8 encoded).
        """
        key_bytes = key.encode("utf-8") if key else None

        self._producer.produce(
            topic=topic,
            value=payload,
            key=key_bytes,
            callback=self._delivery_callback,
        )
        # Flush to ensure delivery before returning.
        remaining = self._producer.flush(timeout=10.0)
        if remaining > 0:
            logger.warning(
                "Kafka flush incomplete: %d messages still in queue", remaining
            )

    def close(self) -> None:
        """Flush all pending messages and release producer resources."""
        logger.info("Closing KafkaProducer, flushing remaining messages")
        remaining = self._producer.flush(timeout=30.0)
        if remaining > 0:
            logger.warning(
                "KafkaProducer closed with %d unflushed messages", remaining
            )
        else:
            logger.info("KafkaProducer closed cleanly")
