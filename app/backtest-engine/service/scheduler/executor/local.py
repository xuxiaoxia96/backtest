"""Local multiprocessing executor backend.

Wraps :class:`~backtest_engine.service.scheduler.worker_pool.WorkerPool`
behind the :class:`ExecutorBackend` protocol so the unified
:class:`~backtest_engine.service.scheduler.dispatcher.Dispatcher` can
drive local workers without knowing the implementation details.
"""

import logging
import time
from multiprocessing import Event as create_event

from backtest_engine.service.scheduler.executor.base import (
    ExecutorBackend,
    RunningTaskInfo,
    TaskResult,
)
from backtest_engine.service.scheduler.worker_pool import WorkerPool

logger = logging.getLogger(__name__)


class LocalExecutor:
    """ExecutorBackend backed by a local multiprocessing WorkerPool.

    Args:
        pool: An already-configured :class:`WorkerPool`.
    """

    def __init__(self, pool: WorkerPool) -> None:
        self._pool = pool
        # task_id → multiprocessing.Event used for preemption
        self._preempt_events: dict[str, object] = {}

    # -- ExecutorBackend interface -----------------------------------------

    def submit(self, task: dict) -> None:
        task_id: str = task["task_id"]
        preempt_event = create_event()
        self._preempt_events[task_id] = preempt_event
        self._pool.submit(task, preempt_event)

    def cancel(self, task_id: str) -> None:
        worker = self._pool.get_worker(task_id)
        if worker is not None:
            worker.preempt_event.set()
        else:
            # Worker may have been submitted but not tracked by pool lookup;
            # fall back to the preempt event we stored at submit time.
            evt = self._preempt_events.get(task_id)
            if evt is not None:
                evt.set()

    def has_capacity(self) -> bool:
        return self._pool.has_capacity()

    def get_running_tasks(self) -> list[RunningTaskInfo]:
        return [
            RunningTaskInfo(
                task_id=w.task_id,
                priority=w.priority,
                start_time=w.start_time,
            )
            for w in self._pool.get_running()
        ]

    def collect_results(self) -> list[TaskResult]:
        raw_results = self._pool.cleanup_finished()
        results: list[TaskResult] = []
        for r in raw_results:
            task_id = r.get("task_id", "unknown")
            status = r.get("status", "failed").lower()
            # Normalise 'completed' → 'success'
            if status == "completed":
                status = "success"

            extra: dict = {}
            if r.get("worker_pid") is not None:
                extra["worker_pid"] = str(r["worker_pid"])

            results.append(TaskResult(
                task_id=task_id,
                priority=r.get("priority", 5),
                status=status,
                elapsed_seconds=r.get("elapsed_seconds", 0.0),
                error=r.get("error"),
                checkpoint=r.get("checkpoint"),
                extra=extra,
            ))

            # Clean up preempt event reference
            self._preempt_events.pop(task_id, None)

        return results

    def collect_progress(self) -> list[dict]:
        return self._pool.collect_progress()

    def shutdown(self) -> None:
        self._pool.signal_all_stop()
        self._pool.join_all(timeout=15.0)
