"""Unified dispatcher -- main scheduling loop for the backtest engine.

The Dispatcher polls task queues in priority order, maintains a
local min-heap of pending tasks, dispatches them via an
:class:`~backtest_engine.service.scheduler.executor.base.ExecutorBackend`,
collects results, and publishes completion/failure events.

The same Dispatcher class works for both local multiprocessing and
Ray-distributed execution; the only difference is which
``ExecutorBackend`` implementation is injected at construction time.
"""

import heapq
import json
import logging
import threading
import time
from typing import Optional

from backtest_engine.components.mq.base import Message, QueueConsumer, QueueProducer
from backtest_engine.service.scheduler.checkpoint import CheckpointManager
from backtest_engine.service.scheduler.executor.base import ExecutorBackend, TaskResult
from backtest_engine.service.scheduler.priority import (
    MIN_PREEMPT_DIFF,
    topic_for_priority,
)
from backtest_engine.service.scheduler.state import TaskStateManager

logger = logging.getLogger(__name__)

# Topics ordered from highest to lowest priority.
PRIORITY_TOPICS: list[str] = [
    "backtest.tasks.high",
    "backtest.tasks.normal",
    "backtest.tasks.low",
]

# Numeric priority values aligned with the topic order.
TOPIC_PRIORITY: dict[str, int] = {
    "backtest.tasks.high": 1,
    "backtest.tasks.normal": 5,
    "backtest.tasks.low": 9,
}

# Topic for publishing task results.
RESULT_TOPIC: str = "backtest.results"

# Topic for cancel commands.
CANCEL_TOPIC: str = "backtest.tasks.cancel"


class Dispatcher:
    """Scheduling loop that bridges the message queue and an executor backend.

    Args:
        consumer: Queue consumer for reading task messages.
        producer: Queue producer for publishing result events.
        executor: Any :class:`ExecutorBackend` implementation.
        config: Application configuration dict (from scheduler.yaml).
        state_manager: TaskStateManager for Redis status tracking.
        checkpoint_manager: CheckpointManager for resumable execution.
    """

    def __init__(
        self,
        consumer: QueueConsumer,
        producer: QueueProducer,
        executor: ExecutorBackend,
        config: dict,
        state_manager: TaskStateManager,
        checkpoint_manager: CheckpointManager,
    ) -> None:
        self._consumer = consumer
        self._producer = producer
        self._executor = executor
        self._config = config
        self._state = state_manager
        self._checkpoint = checkpoint_manager

        self._running_flag = threading.Event()
        self._running_flag.set()

        # Min-heap of (priority, counter, task_dict).
        self._pending: list[tuple[int, int, dict]] = []
        self._pending_counter: int = 0

        # Set of cancelled task IDs.
        self._cancelled: set[str] = set()

        self._scheduler_id: str = config.get("scheduler", {}).get(
            "id", f"scheduler-{id(self)}"
        )

        logger.info("Dispatcher initialised (scheduler_id=%s)", self._scheduler_id)

    # ------------------------------------------------------------------
    # Main loop
    # ------------------------------------------------------------------

    def run(self) -> None:
        """Execute the main scheduling loop.

        The loop runs until :meth:`shutdown` is called.  Each iteration:
        1. Poll cancel topic.
        2. Poll task queues → pending heap.
        3. Collect results from finished tasks.
        4. Collect progress updates.
        5. Dispatch pending tasks when slots are available.
        6. Check if preemption is needed.
        """
        logger.info("Dispatcher entering main loop")

        while self._running_flag.is_set():
            try:
                self._poll_cancels()
                self._poll_new_tasks()
                self._collect_results()
                self._collect_progress()
                self._dispatch_pending()
                self._check_preemption()

                time.sleep(0.1)

            except Exception:
                logger.exception("Unhandled error in dispatcher loop")
                time.sleep(1.0)

        logger.info("Dispatcher main loop exited")

    # ------------------------------------------------------------------
    # Cancel handling
    # ------------------------------------------------------------------

    def _poll_cancels(self) -> None:
        """Drain the cancel topic and signal running tasks."""
        while True:
            msg = self._consumer.poll(topics=[CANCEL_TOPIC], timeout=0.0)
            if msg is None:
                break
            try:
                payload = json.loads(msg.value)
                task_id = payload.get("task_id")
                if task_id:
                    self._cancelled.add(task_id)
                    self._state.set_status(task_id, "CANCELLED", extra={
                        "cancelled_by": payload.get("cancelled_by", "user"),
                    })
                    self._checkpoint.delete(task_id)
                    self._executor.cancel(task_id)
            except Exception:
                logger.exception("Failed to parse cancel message")
            finally:
                self._consumer.ack(msg)

    # ------------------------------------------------------------------
    # Task polling
    # ------------------------------------------------------------------

    def _poll_new_tasks(self) -> None:
        """Consume task messages from priority topics and enqueue them."""
        for topic in PRIORITY_TOPICS:
            msg = self._consumer.poll(topics=[topic], timeout=0.0)
            if msg is None:
                continue

            try:
                task = json.loads(msg.value)
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                logger.error("Invalid task payload: %s", exc)
                self._consumer.ack(msg)
                continue

            task_id: str = task.get("task_id", "")
            if not task_id:
                logger.error("Task message missing 'task_id', skipping")
                self._consumer.ack(msg)
                continue

            priority: int = TOPIC_PRIORITY.get(msg.topic, 5)
            task["priority"] = priority

            # Skip already-cancelled tasks.
            if task_id in self._cancelled:
                logger.info("Skipping cancelled task %s", task_id)
                self._cancelled.discard(task_id)
                self._consumer.ack(msg)
                self._publish_result({"task_id": task_id, "status": "cancelled"})
                self._state.set_status(task_id, "CANCELLED")
                continue

            # Load checkpoint for resume tasks.
            if task.get("resume_from_checkpoint"):
                checkpoint = self._checkpoint.load(task_id)
                if checkpoint is not None:
                    task["checkpoint"] = checkpoint
                    logger.info(
                        "Loaded checkpoint for resuming task %s (bar_index=%d)",
                        task_id,
                        checkpoint.get("bar_index", -1),
                    )
                else:
                    logger.warning(
                        "Task %s requested checkpoint resume but no checkpoint "
                        "found; starting from scratch",
                        task_id,
                    )

            self._consumer.ack(msg)
            self._state.set_status(task_id, "PENDING")

            heapq.heappush(self._pending, (priority, self._pending_counter, task))
            self._pending_counter += 1

            logger.info(
                "Enqueued task %s (priority=%d, pending_heap_size=%d)",
                task_id, priority, len(self._pending),
            )

    # ------------------------------------------------------------------
    # Result collection
    # ------------------------------------------------------------------

    def _collect_results(self) -> None:
        """Harvest finished tasks and publish their results."""
        results = self._executor.collect_results()
        for tr in results:
            state_status = self._map_status(tr.status)

            # Build extra fields for state.
            extra: dict = {}
            if tr.elapsed_seconds:
                extra["elapsed_seconds"] = str(tr.elapsed_seconds)
            if tr.error:
                extra["error"] = str(tr.error)
            extra.update(tr.extra)

            self._state.set_status(tr.task_id, state_status, extra=extra)

            # Publish result to results topic.
            result_payload: dict = {
                "task_id": tr.task_id,
                "status": tr.status,
                "priority": tr.priority,
            }
            if tr.elapsed_seconds:
                result_payload["elapsed_seconds"] = tr.elapsed_seconds
            if tr.error:
                result_payload["error"] = tr.error
            if tr.checkpoint:
                result_payload["checkpoint"] = tr.checkpoint
            result_payload.update(tr.extra)
            self._publish_result(result_payload)

            # Checkpoint management.
            if state_status == "PREEMPTED":
                if tr.checkpoint:
                    self._checkpoint.save(
                        task_id=tr.task_id,
                        bar_index=tr.checkpoint.get("bar_index", 0),
                        account_state=tr.checkpoint.get("account_state", {}),
                        data_info=tr.checkpoint.get("data_info", {}),
                    )
                self._requeue_preempted_task(tr)
            elif state_status in ("SUCCESS", "FAILED", "CANCELLED"):
                self._checkpoint.delete(tr.task_id)

            logger.info(
                "Collected result for task %s: status=%s",
                tr.task_id, state_status,
            )

    def _requeue_preempted_task(self, tr: TaskResult) -> None:
        """Publish a preempted task back to its original priority topic."""
        topic = topic_for_priority(tr.priority)

        requeue_msg: dict = {
            "task_id": tr.task_id,
            "priority": tr.priority,
            "resume_from_checkpoint": True,
        }
        # Preserve original task fields if available.
        for key in ("strategy", "symbols", "start_date", "end_date",
                     "account", "data_dir", "params"):
            if key in tr.extra:
                requeue_msg[key] = tr.extra[key]

        try:
            payload = json.dumps(requeue_msg).encode("utf-8")
            self._producer.publish(topic=topic, payload=payload, key=tr.task_id)
            self._state.set_status(tr.task_id, "PENDING", extra={
                "info": "Re-queued after preemption",
            })
            logger.info(
                "Re-queued preempted task %s to topic %s (priority=%d)",
                tr.task_id, topic, tr.priority,
            )
        except Exception:
            logger.exception("Failed to re-queue preempted task %s", tr.task_id)

    # ------------------------------------------------------------------
    # Progress collection
    # ------------------------------------------------------------------

    def _collect_progress(self) -> None:
        """Drain progress updates and push them into Redis state."""
        updates = self._executor.collect_progress()
        for update in updates:
            task_id = update.get("task_id", "unknown")
            current = update.get("current", 0)
            total = update.get("total", 0)
            self._state.set_progress(task_id, current, total)

    # ------------------------------------------------------------------
    # Task dispatch
    # ------------------------------------------------------------------

    def _dispatch_pending(self) -> None:
        """Launch tasks for pending items while slots are available."""
        while self._pending and self._executor.has_capacity():
            priority, _, task = heapq.heappop(self._pending)
            task_id = task.get("task_id", "")

            # Skip if cancelled while waiting in queue.
            if task_id in self._cancelled:
                logger.info("Dropping cancelled task %s from pending queue", task_id)
                self._cancelled.discard(task_id)
                self._publish_result({"task_id": task_id, "status": "cancelled"})
                self._state.set_status(task_id, "CANCELLED")
                continue

            self._executor.submit(task)
            self._state.set_status(task_id, "RUNNING", extra={
                "priority": str(priority),
                "dispatched_at": str(time.time()),
                "scheduler_id": self._scheduler_id,
            })

            logger.info(
                "Dispatched task %s (priority=%d)",
                task_id, priority,
            )

    # ------------------------------------------------------------------
    # Preemption
    # ------------------------------------------------------------------

    def _check_preemption(self) -> None:
        """Cancel the lowest-priority running task if a higher-priority
        task is waiting and all slots are occupied."""
        if not self._pending or self._executor.has_capacity():
            return

        running = self._executor.get_running_tasks()
        if not running:
            return

        highest_pending_priority = self._pending[0][0]

        # Find the running task with the lowest priority (highest number).
        victim = max(running, key=lambda rt: rt.priority)

        if victim.priority - highest_pending_priority >= MIN_PREEMPT_DIFF:
            logger.info(
                "Preempting task %s (priority=%d) for pending task (priority=%d)",
                victim.task_id, victim.priority, highest_pending_priority,
            )
            self._executor.cancel(victim.task_id)
            self._state.set_status(victim.task_id, "PREEMPTED", extra={
                "preempted_for_priority": str(highest_pending_priority),
            })

    # ------------------------------------------------------------------
    # Result publishing
    # ------------------------------------------------------------------

    def _publish_result(self, result: dict) -> None:
        """Publish a result dict to the results topic."""
        task_id = result.get("task_id", "unknown")
        try:
            payload = json.dumps(result).encode("utf-8")
            self._producer.publish(topic=RESULT_TOPIC, payload=payload, key=task_id)
            logger.info(
                "Published result for task %s: status=%s",
                task_id, result.get("status"),
            )
        except Exception:
            logger.exception("Failed to publish result for task %s", task_id)

    # ------------------------------------------------------------------
    # Status mapping
    # ------------------------------------------------------------------

    @staticmethod
    def _map_status(status: str) -> str:
        """Map executor result status to state manager status constant.

        Args:
            status: Lowercase status string from TaskResult.

        Returns:
            Canonical uppercase state status string.
        """
        mapping = {
            "success": "SUCCESS",
            "completed": "SUCCESS",
            "failed": "FAILED",
            "preempted": "PREEMPTED",
            "cancelled": "CANCELLED",
        }
        return mapping.get(status.lower(), "FAILED")

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def shutdown(self) -> None:
        """Signal the dispatcher to stop and clean up resources.

        1. Clears the running flag to stop the main loop.
        2. Shuts down the executor (signals workers/actors to stop).
        3. Collects final results.
        4. Closes consumer, producer, state, and checkpoint managers.
        """
        logger.info("Dispatcher shutdown requested")
        self._running_flag.clear()

        # Orderly executor shutdown.
        self._executor.shutdown()

        # Final result collection.
        self._collect_results()

        # Final progress collection.
        self._collect_progress()

        # Close resources.
        for name, resource in [
            ("consumer", self._consumer),
            ("producer", self._producer),
            ("state_manager", self._state),
            ("checkpoint_manager", self._checkpoint),
        ]:
            try:
                resource.close()
            except Exception:
                logger.exception("Error closing %s", name)

        logger.info("Dispatcher shutdown complete")
