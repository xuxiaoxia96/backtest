"""Checkpoint management for preemptable backtest tasks.

Stores checkpoint data in Redis with TTL for resumable execution.
Includes data consistency validation via file metadata triple:
(file_path, file_size, mtime).
"""

import json
import logging
import os
from typing import Optional

import redis

logger = logging.getLogger(__name__)


class CheckpointManager:
    """Save and restore backtest checkpoints via Redis."""

    DEFAULT_TTL = 7200  # 2 hours

    def __init__(self, redis_url: str, ttl: int = None):
        self._redis = redis.Redis.from_url(redis_url, decode_responses=True)
        self._ttl = ttl or self.DEFAULT_TTL

    def save(self, task_id: str, bar_index: int, account_state: dict, data_info: dict) -> None:
        """Save a checkpoint for a task.

        Args:
            task_id: Task UUID.
            bar_index: Current bar index in the data.
            account_state: Serialized account snapshot from Account.snapshot().
            data_info: Data file validation info:
                {file_path: str, file_size: int, mtime: float}
        """
        key = f"checkpoint:{task_id}"
        checkpoint = {
            "task_id": task_id,
            "bar_index": bar_index,
            "account_state": account_state,
            "data_info": data_info,
        }
        self._redis.set(key, json.dumps(checkpoint), ex=self._ttl)
        logger.info("Checkpoint saved for task %s at bar %d", task_id, bar_index)

    def load(self, task_id: str) -> Optional[dict]:
        """Load a checkpoint for a task.

        Returns:
            Checkpoint dict or None if not found.
        """
        key = f"checkpoint:{task_id}"
        raw = self._redis.get(key)
        if not raw:
            return None
        checkpoint = json.loads(raw)
        logger.info("Checkpoint loaded for task %s at bar %d", task_id, checkpoint.get("bar_index", -1))
        return checkpoint

    def delete(self, task_id: str) -> None:
        """Delete a checkpoint after successful completion or cancellation."""
        key = f"checkpoint:{task_id}"
        self._redis.delete(key)
        logger.debug("Checkpoint deleted for task %s", task_id)

    @staticmethod
    def validate_data_consistency(checkpoint_data_info: dict, current_file_path: str) -> bool:
        """Validate that the data file hasn't changed since the checkpoint.

        Compares (file_path, file_size, mtime) triple.

        Args:
            checkpoint_data_info: Saved data_info from checkpoint.
            current_file_path: Current path to the data file.

        Returns:
            True if data is consistent, False otherwise.
        """
        if not os.path.exists(current_file_path):
            logger.warning("Data file not found: %s", current_file_path)
            return False

        stat = os.stat(current_file_path)
        saved_path = checkpoint_data_info.get("file_path", "")
        saved_size = checkpoint_data_info.get("file_size", -1)
        saved_mtime = checkpoint_data_info.get("mtime", -1)

        if current_file_path != saved_path:
            logger.warning("Data file path mismatch: %s vs %s", current_file_path, saved_path)
            return False
        if stat.st_size != saved_size:
            logger.warning("Data file size mismatch: %d vs %d", stat.st_size, saved_size)
            return False
        if abs(stat.st_mtime - saved_mtime) > 1.0:
            logger.warning("Data file mtime mismatch: %f vs %f", stat.st_mtime, saved_mtime)
            return False

        return True

    def close(self) -> None:
        self._redis.close()
