"""Ray actor for distributed backtest execution.

Each :class:`BacktestRunnerActor` occupies 1 CPU on a Ray worker node.
The actor is designed for **pooled reuse**: ``engine_config`` and an
optional ``progress_actor`` handle are bound at creation time, while
per-task parameters (``task_config``, ``data_ref``) are passed to each
``run()`` invocation.  All mutable state is reset at the start of
``run()``, so the same actor can execute an unlimited number of
sequential tasks without being destroyed and recreated.

Concurrency note
----------------
``max_concurrency=2`` allows ``run()`` and ``cancel()`` to execute
concurrently inside the same actor.  The ``_cancelled`` flag is a plain
Python bool; the GIL ensures visibility between the two concurrent calls.
"""

import logging
import time

import ray

logger = logging.getLogger(__name__)


def create_runner_actor_class(ray_config: dict):
    """Create a ``@ray.remote``-decorated Actor class from runtime config.

    This replaces the static ``@ray.remote(num_cpus=1, max_concurrency=2)``
    decorator so that resource requirements, restart policies, and retry
    behaviour can be driven by configuration.

    Args:
        ray_config: Dict with optional keys:
            - num_cpus_per_task (int): CPUs per actor (default 1).
            - memory_per_task (int|None): Bytes of memory per actor.
            - max_restarts (int): Actor crash auto-restart count (default 0).
            - max_task_retries (int): ``run()`` failure auto-retry (default 0).

    Returns:
        A ``ray.remote``-decorated class suitable for ``.remote()`` calls.
    """
    opts = {
        "num_cpus": ray_config.get("num_cpus_per_task", 1),
        "max_concurrency": 2,
        "max_restarts": ray_config.get("max_restarts", 0),
        "max_task_retries": ray_config.get("max_task_retries", 0),
    }
    mem = ray_config.get("memory_per_task")
    if mem is not None:
        opts["memory"] = mem
    return ray.remote(**opts)(BacktestRunnerActor)


class BacktestRunnerActor:
    """Poolable Ray actor that executes backtest tasks.

    Created once with immutable ``engine_config`` and an optional
    ``progress_actor`` handle.  Per-task state is supplied via
    ``run(task_config, data_ref)`` and reset automatically.

    Args:
        engine_config: Engine-level configuration (from engine.yaml).
        progress_actor: Optional handle to a :class:`ProgressActor` for
            push-based progress reporting.  When provided, progress
            updates are fire-and-forget pushed to the central actor
            in addition to being stored locally for pull-based fallback.
    """

    def __init__(
        self,
        engine_config: dict,
        progress_actor: object = None,
    ) -> None:
        self._engine_config = engine_config
        self._progress_actor = progress_actor

        # Per-task state — reset at the start of each run().
        self._task_config: dict | None = None
        self._data_ref: object = None
        self._cancelled: bool = False
        self._bar_index: int = 0
        self._total_bars: int = 0

        # Configure logging inside the actor process.
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        )

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    def run(self, task_config: dict, data_ref: object = None) -> dict:
        """Execute a backtest and return the result dict.

        All mutable state is reset at the start, making the actor safe
        to reuse across multiple sequential tasks.

        Args:
            task_config: Full task configuration dict.
            data_ref: Optional ObjectRef (or nested future) pointing to
                pre-loaded data in the Object Store.

        Returns:
            One of:
            - ``{"status": "SUCCESS", "result": {...}}``
            - ``{"status": "PREEMPTED", "checkpoint": {...}}``
            - ``{"status": "FAILED", "error": str}``
        """
        # ── Reset per-task state ─────────────────────────────────────
        self._task_config = task_config
        self._data_ref = data_ref
        self._cancelled = False
        self._bar_index = 0
        self._total_bars = 0

        task_id = task_config.get("task_id", "unknown")
        logger.info("BacktestRunnerActor.run() started for task %s", task_id)

        # ── Stub mode for smoke testing ──────────────────────────────
        stub_total = task_config.get("_stub_total_bars", 0)
        if stub_total:
            return self._stub_run(stub_total)

        # ── Real backtest via BacktestRunner ─────────────────────────
        try:
            from backtest_engine.service.engine.backtest_runner import BacktestRunner
        except ImportError as exc:
            logger.error("Cannot import BacktestRunner: %s", exc)
            return {"status": "FAILED", "error": str(exc)}

        # Resolve pre-loaded data from the Object Store if available.
        preloaded_data = self._resolve_data_ref(task_id)

        checkpoint = task_config.get("checkpoint")
        runner = BacktestRunner(
            task_config,
            self._engine_config,
            checkpoint,
            preloaded_data=preloaded_data,
        )

        # Build a progress callback that updates actor-level fields
        # and optionally pushes to the central ProgressActor.
        def _progress_cb(current: int, total: int) -> None:
            self._bar_index = current
            self._total_bars = total
            if self._progress_actor is not None:
                try:
                    self._progress_actor.report.remote(task_id, current, total)
                except Exception:
                    pass  # best-effort; fall back to pull model

        result = runner.run(
            should_stop=lambda: self._cancelled,
            progress_callback=_progress_cb,
        )

        logger.info(
            "BacktestRunnerActor.run() finished for task %s: status=%s",
            task_id,
            result.get("status"),
        )
        return result

    def cancel(self) -> None:
        """Signal the running backtest to stop at the next checkpoint.

        Thread-safe: the GIL guarantees that the boolean write is
        visible to the concurrent ``run()`` call.
        """
        task_id = (self._task_config or {}).get("task_id", "unknown")
        logger.info("BacktestRunnerActor.cancel() called for task %s", task_id)
        self._cancelled = True

    def get_progress(self) -> dict:
        """Return the current progress of this actor's backtest.

        Returns:
            Dict with ``task_id``, ``current``, and ``total`` keys.
        """
        return {
            "task_id": (self._task_config or {}).get("task_id", "unknown"),
            "current": self._bar_index,
            "total": self._total_bars,
        }

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _resolve_data_ref(self, task_id: str):
        """Resolve a data_ref which may be a two-level ObjectRef future.

        With async prefetch, ``data_ref`` is the result of
        ``data_manager.get_or_load.remote(...)`` — an ObjectRef whose
        resolved value is *itself* an ObjectRef (the cached data ref).
        We resolve both levels here.

        Returns:
            A pandas DataFrame, or None on failure.
        """
        if self._data_ref is None:
            return None

        try:
            # Level 1: resolve the outer future (DataManager remote call).
            inner_ref = ray.get(self._data_ref)
            if inner_ref is None:
                return None
            # Level 2: resolve the inner ObjectRef (cached DataFrame).
            preloaded_data = ray.get(inner_ref)
            logger.info(
                "Resolved data_ref for task %s (%d rows)",
                task_id, len(preloaded_data),
            )
            return preloaded_data
        except Exception as exc:
            logger.warning(
                "Failed to resolve data_ref for task %s, "
                "falling back to disk load: %s",
                task_id, exc,
            )
            return None

    def _stub_run(self, total_bars: int) -> dict:
        """Simulate a backtest without real data (for smoke testing).

        Iterates ``total_bars`` steps with a 10 ms sleep per step,
        honouring cancellation.

        Args:
            total_bars: Number of fake bars to simulate.

        Returns:
            Result dict with status SUCCESS or PREEMPTED.
        """
        task_id = (self._task_config or {}).get("task_id", "stub")
        logger.info("Stub run: %d bars for task %s", total_bars, task_id)
        self._total_bars = total_bars

        for i in range(total_bars):
            if self._cancelled:
                logger.info("Stub run preempted at bar %d", i)
                return {
                    "status": "PREEMPTED",
                    "checkpoint": {
                        "bar_index": i,
                        "account_state": {},
                        "data_info": {},
                    },
                    "task_id": task_id,
                    "priority": (self._task_config or {}).get("priority", 5),
                }
            self._bar_index = i
            time.sleep(0.01)

        self._bar_index = total_bars
        logger.info("Stub run complete: %d bars for task %s", total_bars, task_id)
        return {
            "status": "SUCCESS",
            "result": {
                "task_id": task_id,
                "total_bars": total_bars,
            },
        }
