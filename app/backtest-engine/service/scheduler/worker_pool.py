"""Worker pool for managing multiprocessing backtest workers.

Each backtest task runs in its own process so that CPU-bound computation
(vectorized data processing, indicator calculation, order matching) does
not block the scheduler's main event loop.  The pool tracks running
workers, supports preemption via shared Events, and collects results
from finished processes.

Integration with BacktestRunner:
- The worker_fn entry point creates a BacktestRunner from the task config.
- The runner checks preempt_event periodically during bar iteration.
- Progress is reported through a dedicated progress_queue.
- Results (or errors) are sent back via the result_queue.
"""

import logging
import multiprocessing
import os
import time
import traceback
from collections import deque
from dataclasses import dataclass, field
from multiprocessing import Event, Process, Queue
from multiprocessing.synchronize import Event as EventType
from typing import Any, Callable, Optional

logger = logging.getLogger(__name__)


def _pin_process(pid: int, cpu_id: int) -> bool:
    """Pin a process to a specific CPU core.

    Tries ``os.sched_setaffinity`` first (Linux kernel ≥ 2.5.8), then
    falls back to ``psutil.Process.cpu_affinity`` for cross-platform
    support (macOS, Windows).

    Args:
        pid: OS process ID to pin.
        cpu_id: Logical CPU core index to pin the process to.

    Returns:
        True if affinity was set successfully, False otherwise.
    """
    # Linux native — fastest, no extra dependency
    if hasattr(os, "sched_setaffinity"):
        try:
            os.sched_setaffinity(pid, {cpu_id})
            logger.debug("Pinned pid=%d to CPU %d via os.sched_setaffinity", pid, cpu_id)
            return True
        except OSError as exc:
            logger.warning(
                "os.sched_setaffinity failed for pid=%d cpu=%d: %s", pid, cpu_id, exc
            )

    # Cross-platform fallback: psutil
    try:
        import psutil  # optional dependency

        psutil.Process(pid).cpu_affinity([cpu_id])
        logger.debug("Pinned pid=%d to CPU %d via psutil", pid, cpu_id)
        return True
    except ImportError:
        logger.debug("psutil not available; CPU affinity binding skipped for pid=%d", pid)
    except Exception as exc:
        logger.warning(
            "psutil.cpu_affinity failed for pid=%d cpu=%d: %s", pid, cpu_id, exc
        )

    return False


@dataclass
class WorkerInfo:
    """Metadata about a running worker process.

    Attributes:
        pid: OS process ID (set after the process starts).
        process: The multiprocessing.Process handle.
        task_id: Unique identifier for the backtest task.
        priority: Numeric priority (lower value = higher priority).
        preempt_event: Shared event the worker checks periodically;
                       when set, the worker should save a checkpoint
                       and exit gracefully.
        start_time: Epoch timestamp when the worker was launched.
        result_queue: Queue for the worker to send its result back.
        progress_queue: Queue for the worker to send progress updates.
    """

    pid: Optional[int]
    process: Process
    task_id: str
    priority: int
    preempt_event: EventType
    start_time: float
    result_queue: Queue = field(repr=False)
    progress_queue: Queue = field(repr=False)
    cpu_id: Optional[int] = None  # CPU core this worker is pinned to (None = unpinned)


def _build_progress_callback(
    task_id: str,
    progress_queue: Queue,
) -> Callable[[int, int], None]:
    """Create a progress callback that sends updates through a queue.

    The callback is called by the BacktestRunner on each bar (or at a
    configured interval) with (current_bar_index, total_bars).

    Args:
        task_id: Task UUID for identification in progress messages.
        progress_queue: Multiprocessing queue to send progress dicts.

    Returns:
        A callable(current: int, total: int) -> None.
    """

    def _callback(current: int, total: int) -> None:
        try:
            progress_queue.put_nowait({
                "task_id": task_id,
                "current": current,
                "total": total,
            })
        except Exception:
            # Non-critical: progress is best-effort.  If the queue is
            # full or broken, silently skip rather than crashing the
            # backtest.
            pass

    return _callback


def worker_fn(
    task_config: dict,
    preempt_event: EventType,
    result_queue: Queue,
    progress_queue: Queue,
    engine_config: Optional[dict] = None,
) -> None:
    """Entry point executed inside each worker process.

    This function is the target of multiprocessing.Process.  It receives
    the full task configuration, runs the BacktestRunner, and pushes
    the result (or error) back through ``result_queue``.

    Args:
        task_config: Dictionary containing all parameters needed to
                     execute the backtest (task_id, strategy, symbols,
                     date range, account settings, checkpoint, etc.).
        preempt_event: When this event is set by the scheduler, the
                       worker should checkpoint its state and exit.
        result_queue: Queue to send the result dict back to the parent.
        progress_queue: Queue to send progress updates to the parent.
        engine_config: Engine-level configuration (from engine.yaml).
    """
    task_id = task_config.get("task_id", "unknown")
    pid = os.getpid()
    worker_logger = logging.getLogger(f"worker.{task_id}")
    worker_logger.info("Worker started for task %s (pid=%d)", task_id, pid)

    try:
        # ------------------------------------------------------------------
        # Build the progress callback
        # ------------------------------------------------------------------
        progress_cb = _build_progress_callback(task_id, progress_queue)

        # ------------------------------------------------------------------
        # Attempt to import and run the BacktestRunner.
        # If the engine module is not available (e.g. in tests or
        # during development), fall back to a stub that signals
        # completion without doing real work.
        # ------------------------------------------------------------------
        try:
            from backtest_engine.service.engine.backtest_runner import BacktestRunner
        except ImportError:
            worker_logger.warning(
                "backtest_engine.service.engine.backtest_runner.BacktestRunner not available; "
                "using stub execution for task %s",
                task_id,
            )
            # Stub: simulate work with preemption support
            result = _stub_run(task_config, preempt_event, progress_cb, worker_logger)
            result_queue.put(result, timeout=10)
            return

        # ------------------------------------------------------------------
        # Create and run the BacktestRunner
        # ------------------------------------------------------------------
        checkpoint = task_config.get("checkpoint")
        runner = BacktestRunner(task_config, engine_config=engine_config, checkpoint=checkpoint)
        result = runner.run(
            preempt_event=preempt_event,
            progress_callback=progress_cb,
        )

        # Normalise the result to ensure it always contains the required
        # fields.
        if not isinstance(result, dict):
            result = {"raw_result": str(result)}
        result.setdefault("task_id", task_id)

        # Determine final status based on preempt_event state.
        if preempt_event.is_set():
            result["status"] = "preempted"
            worker_logger.info(
                "Worker for task %s was preempted (pid=%d)", task_id, pid,
            )
        else:
            result.setdefault("status", "success")
            worker_logger.info(
                "Worker for task %s finished successfully (pid=%d)",
                task_id,
                pid,
            )

    except Exception as exc:
        worker_logger.exception("Worker for task %s failed: %s", task_id, exc)
        result = {
            "task_id": task_id,
            "status": "failed",
            "error": str(exc),
            "traceback": traceback.format_exc(),
        }

    # ------------------------------------------------------------------
    # Send the result back to the parent process.
    # ------------------------------------------------------------------
    try:
        result_queue.put(result, timeout=10)
    except Exception as exc:
        worker_logger.error("Failed to send result for task %s: %s", task_id, exc)


def _stub_run(
    task_config: dict,
    preempt_event: EventType,
    progress_cb: Callable[[int, int], None],
    worker_logger: logging.Logger,
) -> dict:
    """Stub backtest execution used when BacktestRunner is unavailable.

    Simulates iterating through bars with periodic preemption checks
    and progress reporting.  Useful for integration testing of the
    scheduler layer without a full engine.

    Args:
        task_config: Task configuration dict.
        preempt_event: Preemption event.
        progress_cb: Progress callback.
        worker_logger: Logger for this worker.

    Returns:
        Result dict with task_id and status.
    """
    task_id = task_config.get("task_id", "unknown")
    total_bars = task_config.get("_stub_total_bars", 100)
    start_bar = task_config.get("_stub_start_bar", 0)

    for i in range(start_bar, total_bars):
        if preempt_event.is_set():
            worker_logger.info("Stub worker preempted at bar %d/%d", i, total_bars)
            return {
                "task_id": task_id,
                "status": "preempted",
                "bar_index": i,
            }

        # Report progress every 10 bars
        if i % 10 == 0:
            progress_cb(i, total_bars)

        # Small sleep to simulate computation
        time.sleep(0.001)

    progress_cb(total_bars, total_bars)
    return {
        "task_id": task_id,
        "status": "success",
        "message": "Stub execution completed",
        "total_bars": total_bars,
    }


class WorkerPool:
    """Manage a fixed-size pool of backtest worker processes.

    The pool does *not* use a generic process pool executor because
    backtest workers need per-task preemption events and priority
    tracking, which are not natively supported by
    ``concurrent.futures.ProcessPoolExecutor``.

    Args:
        max_workers: Maximum number of concurrent worker processes.
    """

    def __init__(
        self,
        max_workers: int,
        engine_config: Optional[dict] = None,
        cpu_pinning: bool = False,
        cpu_list: Optional[list[int]] = None,
    ) -> None:
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")
        self._max_workers = max_workers
        self._engine_config = engine_config or {}
        self._workers: dict[str, WorkerInfo] = {}  # task_id -> WorkerInfo

        # CPU affinity slot pool ----------------------------------------
        self._cpu_pinning = cpu_pinning
        if cpu_pinning:
            # Use the explicitly configured list, or fall back to the
            # first max_workers logical CPU indices (0, 1, 2, ...).
            slots = (cpu_list or list(range(max_workers)))[:max_workers]
            self._cpu_slots: deque[int] = deque(slots)
            logger.info(
                "WorkerPool created: max_workers=%d, cpu_pinning=True, cpu_list=%s",
                max_workers,
                list(self._cpu_slots),
            )
        else:
            self._cpu_slots = deque()
            logger.info("WorkerPool created: max_workers=%d", max_workers)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def max_workers(self) -> int:
        """Maximum number of concurrent workers."""
        return self._max_workers

    def submit(self, task_msg: dict, preempt_event: EventType) -> WorkerInfo:
        """Launch a new worker process for the given task.

        Callers must verify capacity via :meth:`has_capacity` before
        calling this method; submitting beyond capacity raises
        ``RuntimeError``.

        Args:
            task_msg: Parsed task message dict (must contain "task_id").
            preempt_event: Shared event for preemption signalling.

        Returns:
            WorkerInfo describing the newly started worker.

        Raises:
            RuntimeError: If the pool has no idle slots.
        """
        if not self.has_capacity():
            raise RuntimeError(
                f"WorkerPool at capacity ({self._max_workers}); "
                "cannot submit new task"
            )

        task_id: str = task_msg["task_id"]
        priority: int = task_msg.get("priority", 5)

        result_queue: Queue = Queue()
        progress_queue: Queue = Queue()

        process = Process(
            target=worker_fn,
            args=(task_msg, preempt_event, result_queue, progress_queue, self._engine_config),
            name=f"bt-worker-{task_id}",
            daemon=True,
        )
        process.start()

        # CPU affinity binding ------------------------------------------
        cpu_id: Optional[int] = None
        if self._cpu_pinning and self._cpu_slots and process.pid is not None:
            cpu_id = self._cpu_slots.popleft()
            if not _pin_process(process.pid, cpu_id):
                # Pinning failed; return the slot so it can be reused.
                self._cpu_slots.appendleft(cpu_id)
                cpu_id = None

        info = WorkerInfo(
            pid=process.pid,
            process=process,
            task_id=task_id,
            priority=priority,
            preempt_event=preempt_event,
            start_time=time.time(),
            result_queue=result_queue,
            progress_queue=progress_queue,
            cpu_id=cpu_id,
        )
        self._workers[task_id] = info
        logger.info(
            "Submitted task %s to worker pid=%s (priority=%d, cpu=%s, running=%d/%d)",
            task_id,
            process.pid,
            priority,
            cpu_id if cpu_id is not None else "any",
            len(self._workers),
            self._max_workers,
        )
        return info

    def get_worker(self, task_id: str) -> Optional[WorkerInfo]:
        """Get worker info for a specific task.

        Args:
            task_id: The task ID to look up.

        Returns:
            WorkerInfo if the task is tracked, None otherwise.
        """
        return self._workers.get(task_id)

    def get_running(self) -> list[WorkerInfo]:
        """Return a list of currently running worker infos."""
        return [w for w in self._workers.values() if w.process.is_alive()]

    def get_all_tracked(self) -> list[WorkerInfo]:
        """Return all tracked workers (alive or finished but not yet collected)."""
        return list(self._workers.values())

    def get_idle_count(self) -> int:
        """Return the number of available worker slots."""
        running = len([w for w in self._workers.values() if w.process.is_alive()])
        return max(0, self._max_workers - running)

    def has_capacity(self) -> bool:
        """Return True if at least one worker slot is available."""
        return self.get_idle_count() > 0

    def find_lowest_priority(self) -> Optional[WorkerInfo]:
        """Find the running worker with the lowest priority (highest numeric value).

        Returns:
            The WorkerInfo with the highest priority number among
            currently alive workers, or None if no workers are running.
        """
        running = self.get_running()
        if not running:
            return None
        return max(running, key=lambda w: w.priority)

    def collect_progress(self) -> list[dict]:
        """Drain progress updates from all workers' progress queues.

        Returns a list of progress dicts, each containing:
        - task_id: str
        - current: int (current bar index)
        - total: int (total number of bars)

        Returns:
            List of progress update dicts. May be empty.
        """
        updates: list[dict] = []

        for task_id, info in list(self._workers.items()):
            # Drain all available progress messages from this worker
            while True:
                try:
                    progress = info.progress_queue.get_nowait()
                    updates.append(progress)
                except Exception:
                    # Queue is empty or broken -- move on
                    break

        return updates

    def cleanup_finished(self) -> list[dict]:
        """Collect results from all finished worker processes.

        Finished workers are joined and removed from the internal
        tracking dict.  Their progress queues are drained one final
        time to capture any remaining updates.

        Returns:
            A list of result dicts retrieved from each finished
            worker's result queue.
        """
        finished_task_ids: list[str] = []
        results: list[dict] = []

        for task_id, info in list(self._workers.items()):
            if not info.process.is_alive():
                finished_task_ids.append(task_id)

                # Final drain of the progress queue
                while True:
                    try:
                        info.progress_queue.get_nowait()
                    except Exception:
                        break

                # Drain the result queue
                result: Optional[dict] = None
                try:
                    if not info.result_queue.empty():
                        result = info.result_queue.get_nowait()
                except Exception as exc:
                    logger.warning(
                        "Failed to retrieve result for task %s: %s",
                        task_id,
                        exc,
                    )

                # Return CPU slot to the pool before joining
                if info.cpu_id is not None:
                    self._cpu_slots.append(info.cpu_id)
                    logger.debug(
                        "Released CPU %d back to pool (task %s)", info.cpu_id, task_id
                    )

                # Join the process to clean up OS resources
                info.process.join(timeout=5)
                exit_code = info.process.exitcode

                if result is None:
                    result = {
                        "task_id": task_id,
                        "status": "failed" if exit_code != 0 else "success",
                        "exit_code": exit_code,
                    }

                result["elapsed_seconds"] = time.time() - info.start_time
                result["worker_pid"] = info.pid
                results.append(result)

                logger.info(
                    "Worker for task %s finished: exit_code=%s status=%s elapsed=%.1fs",
                    task_id,
                    exit_code,
                    result.get("status", "unknown"),
                    result["elapsed_seconds"],
                )

        # Remove finished workers from tracking
        for task_id in finished_task_ids:
            del self._workers[task_id]

        return results

    def signal_all_stop(self) -> None:
        """Signal all running workers to stop via their preempt_events.

        This is used during graceful shutdown to tell all workers to
        checkpoint and exit.
        """
        for worker in self.get_running():
            logger.info("Signalling worker %s (pid=%s) to stop", worker.task_id, worker.pid)
            worker.preempt_event.set()

    def join_all(self, timeout: float = 15.0) -> None:
        """Wait for all tracked workers to finish.

        Args:
            timeout: Maximum seconds to wait for each worker process.
        """
        for task_id, info in list(self._workers.items()):
            if info.process.is_alive():
                logger.info(
                    "Waiting for worker %s (pid=%s) to finish (timeout=%.1fs)",
                    task_id,
                    info.pid,
                    timeout,
                )
                info.process.join(timeout=timeout)
                if info.process.is_alive():
                    logger.warning(
                        "Worker %s (pid=%s) did not finish within timeout; terminating",
                        task_id,
                        info.pid,
                    )
                    info.process.terminate()
                    info.process.join(timeout=5)
