"""Executor backend protocol and shared data types.

Defines the :class:`ExecutorBackend` Protocol that abstracts over
different execution strategies (local multiprocessing, Ray, etc.) and
the lightweight data types used to communicate between the dispatcher
and executor layers.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable


@dataclass
class RunningTaskInfo:
    """Lightweight view of a running task for preemption decisions.

    The dispatcher uses this to compare priorities and choose victims
    without knowing how the task is actually being executed.
    """

    task_id: str
    priority: int
    start_time: float = field(default_factory=time.time)


@dataclass
class TaskResult:
    """Standardised result returned by an executor after task completion.

    Attributes:
        task_id: Unique identifier for the backtest task.
        priority: Numeric priority of the task.
        status: Lowercase canonical status (``success``, ``failed``,
                ``preempted``, ``cancelled``).
        elapsed_seconds: Wall-clock time the task was running.
        error: Error message if the task failed, ``None`` otherwise.
        checkpoint: Checkpoint dict for preempted tasks, ``None``
                    otherwise.
        extra: Any additional key-value pairs from the executor.
    """

    task_id: str
    priority: int
    status: str  # always lowercase
    elapsed_seconds: float = 0.0
    error: str | None = None
    checkpoint: dict | None = None
    extra: dict = field(default_factory=dict)


@runtime_checkable
class ExecutorBackend(Protocol):
    """Protocol that every executor backend must implement.

    The :class:`Dispatcher` depends only on this interface, never on
    concrete executor classes.
    """

    def submit(self, task: dict) -> None:
        """Submit a task for execution.

        The executor is responsible for creating whatever internal
        tracking structures it needs (workers, actors, etc.).

        Args:
            task: Full task configuration dict.  Must contain at least
                  ``task_id`` and ``priority``.
        """
        ...

    def cancel(self, task_id: str) -> None:
        """Signal a running task to stop.

        Args:
            task_id: ID of the task to cancel.
        """
        ...

    def has_capacity(self) -> bool:
        """Return ``True`` if the executor can accept at least one more task."""
        ...

    def get_running_tasks(self) -> list[RunningTaskInfo]:
        """Return lightweight info about all currently running tasks."""
        ...

    def collect_results(self) -> list[TaskResult]:
        """Harvest completed tasks and return their results.

        Implementations should remove completed tasks from their
        internal tracking so they are not returned again.
        """
        ...

    def collect_progress(self) -> list[dict]:
        """Drain progress updates from running tasks.

        Returns:
            A list of dicts, each containing ``task_id``, ``current``,
            and ``total`` keys.  May be empty.
        """
        ...

    def shutdown(self) -> None:
        """Perform an orderly shutdown of the executor.

        Must signal all running tasks to stop, wait for them to
        finish (with a reasonable timeout), and release resources.
        """
        ...
