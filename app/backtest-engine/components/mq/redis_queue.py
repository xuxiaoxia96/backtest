"""Redis Stream-backed implementations of QueueConsumer and QueueProducer.

Uses Redis Streams with consumer groups for at-least-once delivery,
providing a lightweight alternative to Kafka for smaller deployments.
"""

import logging
from typing import Optional

import redis

from .base import Message, QueueConsumer, QueueProducer

logger = logging.getLogger(__name__)


class RedisStreamConsumer(QueueConsumer):
    """Consume messages from Redis Streams using consumer groups.

    Each stream is treated as a topic. Messages are read via XREADGROUP
    and acknowledged via XACK to ensure at-least-once delivery.

    Args:
        redis_url: Redis connection URL (e.g. "redis://localhost:6379/0").
        group_name: Consumer group name. Will be created if it does not exist.
        consumer_name: Unique name for this consumer within the group.
    """

    def __init__(self, redis_url: str, group_name: str, consumer_name: str) -> None:
        self._redis_url = redis_url
        self._group_name = group_name
        self._consumer_name = consumer_name
        self._initialized_streams: set[str] = set()

        self._client = redis.Redis.from_url(
            redis_url,
            decode_responses=False,
        )
        logger.info(
            "RedisStreamConsumer created: url=%s, group=%s, consumer=%s",
            redis_url,
            group_name,
            consumer_name,
        )

    def _ensure_group(self, stream: str) -> None:
        """Create the consumer group for a stream if it does not already exist.

        Also creates the stream itself (via MKSTREAM) if absent.
        """
        if stream in self._initialized_streams:
            return

        try:
            self._client.xgroup_create(
                name=stream,
                groupname=self._group_name,
                id="0",
                mkstream=True,
            )
            logger.info(
                "Created consumer group '%s' on stream '%s'",
                self._group_name,
                stream,
            )
        except redis.ResponseError as exc:
            # "BUSYGROUP Consumer Group name already exists" is expected
            if "BUSYGROUP" in str(exc):
                logger.debug(
                    "Consumer group '%s' already exists on stream '%s'",
                    self._group_name,
                    stream,
                )
            else:
                raise

        self._initialized_streams.add(stream)

    def poll(self, topics: list[str], timeout: float = 1.0) -> Optional[Message]:
        """Read a single message from the specified Redis streams.

        Args:
            topics: List of Redis stream names to read from.
            timeout: Maximum seconds to block waiting for a message.

        Returns:
            A wrapped Message if available, else None.
        """
        for stream in topics:
            self._ensure_group(stream)

        # Build the streams dict: {stream_name: ">"} means read new messages
        streams = {stream: ">" for stream in topics}

        # block is in milliseconds; count=1 to return a single message
        block_ms = int(timeout * 1000)

        try:
            results = self._client.xreadgroup(
                groupname=self._group_name,
                consumername=self._consumer_name,
                streams=streams,
                count=1,
                block=block_ms,
            )
        except redis.RedisError as exc:
            logger.error("Redis XREADGROUP error: %s", exc)
            raise

        if not results:
            return None

        # results format: [(stream_name_bytes, [(entry_id_bytes, {field: value})])]
        stream_name_bytes, entries = results[0]
        if not entries:
            return None

        entry_id_bytes, fields = entries[0]

        # Decode stream name and entry ID
        stream_name = (
            stream_name_bytes.decode("utf-8")
            if isinstance(stream_name_bytes, bytes)
            else stream_name_bytes
        )
        entry_id = (
            entry_id_bytes.decode("utf-8")
            if isinstance(entry_id_bytes, bytes)
            else entry_id_bytes
        )

        # Extract payload: we store the message under b"payload" key
        payload = fields.get(b"payload", b"")
        key_bytes = fields.get(b"key")
        key_str = key_bytes.decode("utf-8") if key_bytes else None

        return Message(
            topic=stream_name,
            key=key_str,
            value=payload,
            offset=entry_id,  # type: ignore[arg-type]
            partition=None,
            _raw={
                "stream": stream_name,
                "entry_id": entry_id,
            },
        )

    def ack(self, msg: Message) -> None:
        """Acknowledge a message so it is not re-delivered.

        Args:
            msg: The message to acknowledge.
        """
        if msg._raw is None:
            logger.warning("Cannot ack message without raw Redis metadata")
            return

        stream = msg._raw["stream"]
        entry_id = msg._raw["entry_id"]

        try:
            self._client.xack(stream, self._group_name, entry_id)
            logger.debug(
                "Acknowledged message: stream=%s entry_id=%s",
                stream,
                entry_id,
            )
        except redis.RedisError as exc:
            logger.error("Failed to XACK message: %s", exc)
            raise

    def close(self) -> None:
        """Close the Redis connection."""
        logger.info("Closing RedisStreamConsumer")
        try:
            self._client.close()
        except Exception as exc:
            logger.error("Error closing RedisStreamConsumer: %s", exc)


class RedisStreamProducer(QueueProducer):
    """Produce messages to Redis Streams via XADD.

    Args:
        redis_url: Redis connection URL (e.g. "redis://localhost:6379/0").
    """

    def __init__(self, redis_url: str) -> None:
        self._redis_url = redis_url
        self._client = redis.Redis.from_url(
            redis_url,
            decode_responses=False,
        )
        logger.info("RedisStreamProducer created: url=%s", redis_url)

    def publish(self, topic: str, payload: bytes, key: Optional[str] = None) -> None:
        """Add a message to a Redis stream.

        The message is stored with a "payload" field containing the raw
        bytes and an optional "key" field.

        Args:
            topic: Target Redis stream name.
            payload: Message value as raw bytes.
            key: Optional message key for routing/filtering.
        """
        fields: dict[bytes, bytes] = {b"payload": payload}
        if key is not None:
            fields[b"key"] = key.encode("utf-8")

        try:
            entry_id = self._client.xadd(topic, fields)
            logger.debug(
                "Published to stream '%s': entry_id=%s key=%s",
                topic,
                entry_id,
                key,
            )
        except redis.RedisError as exc:
            logger.error("Failed to XADD to stream '%s': %s", topic, exc)
            raise

    def close(self) -> None:
        """Close the Redis connection."""
        logger.info("Closing RedisStreamProducer")
        try:
            self._client.close()
        except Exception as exc:
            logger.error("Error closing RedisStreamProducer: %s", exc)
