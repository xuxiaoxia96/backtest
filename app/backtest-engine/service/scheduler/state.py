"""Task state management via Redis.

Keys: task:{task_id} (hash), TTL=24h
States: PENDING -> RUNNING -> SUCCESS / FAILED / PREEMPTED / CANCELLED
"""

import json
import logging
import time
from typing import Optional

import redis

logger = logging.getLogger(__name__)


class TaskStateManager:
    """Manages task state in Redis for fast status lookups."""

    TTL = 86400  # 24 hours

    def __init__(self, redis_url: str):
        self._redis = redis.Redis.from_url(redis_url, decode_responses=True)

    def set_status(self, task_id: str, status: str, extra: dict = None) -> None:
        """Set task status with optional extra fields.

        Args:
            task_id: Task UUID.
            status: One of PENDING, RUNNING, SUCCESS, FAILED, PREEMPTED, CANCELLED.
            extra: Additional fields to store (e.g., worker_id, error message).
        """
        key = f"task:{task_id}"
        data = {"status": status, "updated_at": time.time()}
        if extra:
            data.update(extra)
        self._redis.hset(key, mapping=data)
        self._redis.expire(key, self.TTL)

    def get_status(self, task_id: str) -> Optional[dict]:
        """Get task status and all stored fields.

        Returns:
            Dict with status and extra fields, or None if not found.
        """
        key = f"task:{task_id}"
        data = self._redis.hgetall(key)
        return data if data else None

    def set_progress(self, task_id: str, current: int, total: int) -> None:
        """Update task progress.

        Args:
            task_id: Task UUID.
            current: Current bar index.
            total: Total number of bars.
        """
        key = f"task:{task_id}"
        percent = round((current / total) * 100, 2) if total > 0 else 0.0
        self._redis.hset(key, mapping={
            "progress_current": str(current),
            "progress_total": str(total),
            "progress_percent": str(percent),
            "updated_at": str(time.time()),
        })
        self._redis.expire(key, self.TTL)

    def set_worker_status(self, worker_id: str, task_id: str, status: str, extra: dict = None) -> None:
        """Update worker status for dashboard monitoring.

        Key: worker:{worker_id}
        """
        key = f"worker:{worker_id}"
        data = {
            "worker_id": worker_id,
            "task_id": task_id or "",
            "status": status,  # idle, running, stopping
            "updated_at": str(time.time()),
        }
        if extra:
            data.update(extra)
        self._redis.hset(key, mapping=data)
        self._redis.expire(key, self.TTL)

    def remove_worker_status(self, worker_id: str) -> None:
        """Remove worker status on shutdown."""
        self._redis.delete(f"worker:{worker_id}")

    def close(self) -> None:
        self._redis.close()
