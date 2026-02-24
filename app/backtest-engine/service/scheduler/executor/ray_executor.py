"""Ray-based executor backend.

Encapsulates all Ray actor management (creation, cancellation,
result polling, shutdown) behind the :class:`ExecutorBackend` protocol.

Enhanced features:

1. **Resource management + fault tolerance** — dynamic ``@ray.remote``
   decoration driven by ``ray_config`` (CPU, memory, restart, retry).
2. **Actor pool** — idle actors are returned to a pool and reused for
   subsequent tasks, eliminating per-task actor creation overhead.
3. **Progress reporting** — push-based via ``ProgressActor`` (O(1) per
   cycle), with pull-based fallback via per-actor ``get_progress()``.
4. **Object Store data caching** — optional ``DataManagerActor`` with
   **async prefetch** (non-blocking ``submit()``; data loads inside the
   actor process, not the Dispatcher loop).
5. **Placement Groups** — optional PACK strategy keeps DataManager,
   ProgressActor, and workers co-located for Object Store locality.
6. **Fan-out** — multi-symbol tasks whose strategy is ``parallelizable``
   are automatically split into per-symbol sub-tasks and merged.
7. **Auto-scaling** — periodically adjusts ``max_workers`` based on
   ``ray.cluster_resources()``, clamped to the configured upper bound.
"""

import logging
import time
from collections import deque
from dataclasses import dataclass, field

import ray

from backtest_engine.service.scheduler.executor.base import (
    ExecutorBackend,
    RunningTaskInfo,
    TaskResult,
)
from backtest_engine.service.scheduler.executor.ray_worker import (
    BacktestRunnerActor,
    create_runner_actor_class,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Internal data structures
# ---------------------------------------------------------------------------

@dataclass
class _RayTask:
    """Tracks an in-flight Ray actor and its associated metadata."""

    task_id: str
    actor: object          # ray.actor.ActorHandle
    result_ref: object     # ray.ObjectRef
    priority: int
    start_time: float = field(default_factory=time.time)


@dataclass
class _FanOutGroup:
    """Tracks a fan-out parent and its sub-task lifecycle."""

    parent_task_id: str
    parent_task: dict             # original task dict
    priority: int
    sub_task_ids: list[str]
    completed_sub_results: dict   # sub_task_id → raw result dict
    start_time: float = field(default_factory=time.time)


# ---------------------------------------------------------------------------
# RayExecutor
# ---------------------------------------------------------------------------

class RayExecutor:
    """ExecutorBackend backed by a pooled Ray actor fleet.

    Args:
        max_workers: Maximum number of concurrent Ray actors.
        engine_config: Engine-level configuration passed to each actor.
        ray_config: Ray-specific configuration dict.
    """

    def __init__(
        self,
        max_workers: int,
        engine_config: dict | None = None,
        ray_config: dict | None = None,
    ) -> None:
        self._max_workers = max_workers
        self._configured_max_workers = max_workers  # immutable upper bound
        self._engine_config = engine_config or {}
        self._ray_config = ray_config or {}

        # Running tasks keyed by task_id.
        self._running: dict[str, _RayTask] = {}

        # Actor pool: idle actors ready for reuse.
        self._idle_actors: deque = deque()

        # Fan-out tracking keyed by parent_task_id.
        self._fan_out_groups: dict[str, _FanOutGroup] = {}
        # Reverse map: sub_task_id → parent_task_id.
        self._sub_to_parent: dict[str, str] = {}

        # Dynamic actor class with resource / fault-tolerance options.
        self._actor_class = create_runner_actor_class(self._ray_config)

        # Auto-scaling state.
        autoscale_cfg = self._ray_config.get("autoscale", {})
        self._autoscale_enabled: bool = autoscale_cfg.get("enabled", False)
        self._autoscale_interval: float = autoscale_cfg.get("interval_seconds", 10.0)
        self._last_autoscale_check: float = 0.0

        # Placement Group (optional).
        self._placement_group = None
        self._pg_bundle_offset = 1  # bundle 0 reserved for DataManager/ProgressActor
        self._init_placement_group()

        # DataManagerActor (optional).
        self._data_manager = None
        self._init_data_manager()

        # ProgressActor (optional, push-based progress).
        self._progress_actor = None
        self._init_progress_actor()

    # -- Initialisation helpers ---------------------------------------------

    def _init_placement_group(self) -> None:
        """Create a Placement Group if configured."""
        pg_cfg = self._ray_config.get("placement_group", {})
        if not pg_cfg.get("enabled", False):
            return

        strategy = pg_cfg.get("strategy", "PACK")
        num_cpus = self._ray_config.get("num_cpus_per_task", 1)

        # Bundle 0: DataManager + ProgressActor (CPU=0, pure I/O).
        # Bundles 1..N: Worker actors.
        bundles = [{"CPU": 0}] + [
            {"CPU": num_cpus} for _ in range(self._max_workers)
        ]

        try:
            pg = ray.util.placement_group(bundles, strategy=strategy)
            ray.get(pg.ready(), timeout=30)
            self._placement_group = pg
            logger.info(
                "Placement group created: strategy=%s, bundles=%d",
                strategy, len(bundles),
            )
        except Exception:
            logger.warning(
                "Failed to create placement group, falling back to default scheduling",
                exc_info=True,
            )
            self._placement_group = None

    def _init_data_manager(self) -> None:
        """Create the DataManagerActor if caching is enabled."""
        if not self._ray_config.get("enable_data_cache", False):
            return

        try:
            from backtest_engine.service.scheduler.executor.data_manager import (
                DataManagerActor,
            )

            data_cache_cfg = self._engine_config.get("data_cache", {})
            ttl = data_cache_cfg.get("ttl_seconds", 3600)
            max_entries = data_cache_cfg.get("max_entries", 50)
            data_dir = self._engine_config.get("data", {}).get(
                "parquet_dir", "../../data/parquet"
            )

            actor_opts: dict = {}
            if self._placement_group is not None:
                from ray.util.scheduling_strategies import (
                    PlacementGroupSchedulingStrategy,
                )
                actor_opts["scheduling_strategy"] = PlacementGroupSchedulingStrategy(
                    placement_group=self._placement_group,
                    placement_group_bundle_index=0,
                )

            self._data_manager = DataManagerActor.options(**actor_opts).remote(
                data_dir=data_dir,
                ttl_seconds=ttl,
                max_entries=max_entries,
            )
            logger.info(
                "DataManagerActor created (ttl=%ds, max_entries=%d)",
                ttl, max_entries,
            )
        except Exception:
            logger.warning(
                "Failed to create DataManagerActor, data caching disabled",
                exc_info=True,
            )
            self._data_manager = None

    def _init_progress_actor(self) -> None:
        """Create the ProgressActor for push-based progress reporting."""
        try:
            from backtest_engine.service.scheduler.executor.progress_actor import (
                ProgressActor,
            )

            actor_opts: dict = {}
            if self._placement_group is not None:
                from ray.util.scheduling_strategies import (
                    PlacementGroupSchedulingStrategy,
                )
                actor_opts["scheduling_strategy"] = PlacementGroupSchedulingStrategy(
                    placement_group=self._placement_group,
                    placement_group_bundle_index=0,
                )

            self._progress_actor = ProgressActor.options(**actor_opts).remote()
            logger.info("ProgressActor created")
        except Exception:
            logger.warning(
                "Failed to create ProgressActor, falling back to pull-based progress",
                exc_info=True,
            )
            self._progress_actor = None

    # -- ExecutorBackend interface -----------------------------------------

    def submit(self, task: dict) -> None:
        task_id = task.get("task_id", "unknown")

        # Check for fan-out eligibility.
        if self._should_fan_out(task):
            self._submit_fan_out(task)
        else:
            self._submit_single(task)

    def cancel(self, task_id: str) -> None:
        # Direct task.
        rt = self._running.get(task_id)
        if rt is not None:
            logger.info("Cancelling Ray actor for task %s", task_id)
            rt.actor.cancel.remote()
            return

        # Fan-out parent: cancel all sub-tasks.
        group = self._fan_out_groups.get(task_id)
        if group is not None:
            logger.info("Cancelling fan-out group for parent task %s", task_id)
            for sub_id in group.sub_task_ids:
                sub_rt = self._running.get(sub_id)
                if sub_rt is not None:
                    try:
                        sub_rt.actor.cancel.remote()
                    except Exception:
                        logger.debug("Failed to cancel sub-task %s", sub_id)

    def has_capacity(self) -> bool:
        self._maybe_autoscale()
        return len(self._running) < self._max_workers

    def get_running_tasks(self) -> list[RunningTaskInfo]:
        return [
            RunningTaskInfo(
                task_id=rt.task_id,
                priority=rt.priority,
                start_time=rt.start_time,
            )
            for rt in self._running.values()
        ]

    def collect_results(self) -> list[TaskResult]:
        if not self._running:
            return []

        refs = [rt.result_ref for rt in self._running.values()]
        try:
            done_refs, _ = ray.wait(refs, num_returns=len(refs), timeout=0.0)
        except Exception:
            logger.exception("ray.wait() failed")
            return []

        if not done_refs:
            return []

        # Build reverse map: ref id → task_id
        ref_to_task: dict[int, str] = {
            id(rt.result_ref): tid for tid, rt in self._running.items()
        }

        results: list[TaskResult] = []
        for done_ref in done_refs:
            task_id = ref_to_task.get(id(done_ref))
            if task_id is None:
                continue

            rt = self._running.pop(task_id, None)
            if rt is None:
                continue

            try:
                raw: dict = ray.get(done_ref)
            except Exception as exc:
                logger.exception("ray.get() failed for task %s", task_id)
                raw = {"status": "FAILED", "error": str(exc)}

            # Return actor to the idle pool for reuse.
            self._release_actor(rt.actor)

            # Check if this is a fan-out sub-task.
            parent_id = self._sub_to_parent.get(task_id)
            if parent_id is not None:
                merged = self._handle_sub_result(task_id, parent_id, raw)
                if merged is not None:
                    results.append(merged)
                continue

            # Regular (non-fan-out) task.
            status = raw.get("status", "FAILED").lower()
            elapsed = time.time() - rt.start_time

            results.append(TaskResult(
                task_id=task_id,
                priority=rt.priority,
                status=status,
                elapsed_seconds=elapsed,
                error=raw.get("error"),
                checkpoint=raw.get("checkpoint"),
                extra={k: v for k, v in raw.items()
                       if k not in ("status", "error", "checkpoint",
                                    "task_id", "priority")},
            ))

        return results

    def collect_progress(self) -> list[dict]:
        if not self._running:
            return []

        # Primary: drain from ProgressActor (single remote call).
        if self._progress_actor is not None:
            try:
                updates = ray.get(
                    self._progress_actor.drain.remote(), timeout=2.0,
                )
                if updates:
                    return updates
            except Exception:
                logger.debug("ProgressActor drain failed, falling back to pull model")

        # Fallback: pull from individual actors.
        return self._collect_progress_pull()

    def shutdown(self) -> None:
        # 1. Cancel all running actors.
        for task_id, rt in list(self._running.items()):
            logger.info("Cancelling actor for task %s during shutdown", task_id)
            try:
                rt.actor.cancel.remote()
            except Exception:
                logger.debug("Failed to cancel actor for task %s", task_id)

        # 2. Wait briefly for actors to finish.
        deadline = time.time() + 15.0
        while self._running and time.time() < deadline:
            self.collect_results()
            time.sleep(0.2)

        # 3. Force-kill any remaining running actors.
        for task_id, rt in list(self._running.items()):
            logger.warning("Force-killing actor for task %s", task_id)
            try:
                ray.kill(rt.actor)
            except Exception:
                logger.debug("ray.kill() failed for task %s", task_id)
        self._running.clear()

        # 4. Kill idle pooled actors.
        while self._idle_actors:
            actor = self._idle_actors.popleft()
            try:
                ray.kill(actor)
            except Exception:
                logger.debug("Failed to kill idle pooled actor")

        # 5. Clean up ProgressActor.
        if self._progress_actor is not None:
            try:
                ray.kill(self._progress_actor)
            except Exception:
                logger.debug("Failed to kill ProgressActor")
            self._progress_actor = None

        # 6. Clean up DataManager.
        if self._data_manager is not None:
            try:
                ray.kill(self._data_manager)
            except Exception:
                logger.debug("Failed to kill DataManagerActor")
            self._data_manager = None

        # 7. Clean up Placement Group.
        if self._placement_group is not None:
            try:
                ray.util.remove_placement_group(self._placement_group)
            except Exception:
                logger.debug("Failed to remove placement group")
            self._placement_group = None

        # 8. Clean up fan-out state.
        self._fan_out_groups.clear()
        self._sub_to_parent.clear()

    # -- Actor pool helpers ------------------------------------------------

    def _acquire_actor(self, *, scheduling_strategy=None) -> object:
        """Get an idle actor from the pool, or create a new one."""
        if self._idle_actors:
            actor = self._idle_actors.popleft()
            logger.debug("Reusing pooled actor (pool_size=%d)", len(self._idle_actors))
            return actor

        # Create a new actor.
        actor_opts: dict = {}
        if scheduling_strategy is not None:
            actor_opts["scheduling_strategy"] = scheduling_strategy
        elif self._placement_group is not None:
            from ray.util.scheduling_strategies import (
                PlacementGroupSchedulingStrategy,
            )
            bundle_idx = min(
                self._pg_bundle_offset + len(self._running),
                self._max_workers,
            )
            actor_opts["scheduling_strategy"] = PlacementGroupSchedulingStrategy(
                placement_group=self._placement_group,
                placement_group_bundle_index=bundle_idx,
            )

        if actor_opts:
            actor = self._actor_class.options(**actor_opts).remote(
                self._engine_config, self._progress_actor,
            )
        else:
            actor = self._actor_class.remote(
                self._engine_config, self._progress_actor,
            )

        logger.debug("Created new actor (pool had 0 idle)")
        return actor

    def _release_actor(self, actor: object) -> None:
        """Return an actor to the idle pool for reuse."""
        if len(self._idle_actors) < self._max_workers:
            self._idle_actors.append(actor)
            logger.debug("Returned actor to pool (pool_size=%d)", len(self._idle_actors))
        else:
            try:
                ray.kill(actor)
            except Exception:
                logger.debug("Failed to kill excess actor")

    # -- Submit helpers ----------------------------------------------------

    def _submit_single(self, task: dict, *, scheduling_strategy=None) -> None:
        """Submit a single task using a pooled or new Ray actor."""
        task_id = task.get("task_id", "unknown")
        priority = task.get("priority", 5)

        # Async data prefetch: returns an unresolved ObjectRef (non-blocking).
        data_ref = self._get_data_ref(task)

        # Acquire actor from pool or create new one.
        actor = self._acquire_actor(scheduling_strategy=scheduling_strategy)

        # Pass task_config and data_ref to run() (not __init__).
        result_ref = actor.run.remote(task, data_ref)

        self._running[task_id] = _RayTask(
            task_id=task_id,
            actor=actor,
            result_ref=result_ref,
            priority=priority,
        )
        logger.info(
            "Launched Ray actor for task %s (priority=%d, running=%d/%d)",
            task_id, priority, len(self._running), self._max_workers,
        )

    def _get_data_ref(self, task: dict) -> object:
        """Kick off async data loading and return the ObjectRef future.

        Returns an unresolved ObjectRef that the actor will resolve
        internally (two-level ``ray.get()``), keeping the Dispatcher
        loop non-blocking.  Returns None if DataManager is unavailable.
        """
        if self._data_manager is None:
            return None

        try:
            codes = task.get("codes", [])
            start_date = task.get("start_date", "")
            end_date = task.get("end_date", "")
            if not codes or not start_date or not end_date:
                return None

            # Non-blocking: returns an ObjectRef immediately.
            return self._data_manager.get_or_load.remote(codes, start_date, end_date)
        except Exception:
            logger.debug(
                "DataManager prefetch failed for task %s, actor will load from disk",
                task.get("task_id", "unknown"),
            )
            return None

    # -- Progress helpers --------------------------------------------------

    def _collect_progress_pull(self) -> list[dict]:
        """Original pull-based progress collection (fallback)."""
        progress_refs = []
        ref_to_task: dict[int, str] = {}
        for task_id, rt in self._running.items():
            try:
                pref = rt.actor.get_progress.remote()
                progress_refs.append(pref)
                ref_to_task[id(pref)] = task_id
            except Exception:
                logger.debug("Failed to call get_progress on task %s", task_id)

        if not progress_refs:
            return []

        try:
            done_refs, _ = ray.wait(
                progress_refs, num_returns=len(progress_refs), timeout=2.0,
            )
        except Exception:
            logger.debug("ray.wait() for progress failed")
            return []

        progress_list: list[dict] = []
        for pref in done_refs:
            try:
                info = ray.get(pref)
                if isinstance(info, dict) and info.get("total", 0) > 0:
                    progress_list.append(info)
            except Exception:
                pass

        return progress_list

    # -- Auto-scaling helpers ----------------------------------------------

    def _maybe_autoscale(self) -> None:
        """Periodically adjust max_workers based on cluster resources."""
        if not self._autoscale_enabled:
            return

        now = time.time()
        if now - self._last_autoscale_check < self._autoscale_interval:
            return
        self._last_autoscale_check = now

        try:
            resources = ray.cluster_resources()
            available_cpus = resources.get("CPU", 0)
            cpus_per_task = self._ray_config.get("num_cpus_per_task", 1)

            cluster_capacity = (
                int(available_cpus / cpus_per_task) if cpus_per_task > 0 else 0
            )

            new_max = max(1, min(cluster_capacity, self._configured_max_workers))

            if new_max != self._max_workers:
                logger.info(
                    "Auto-scaling: max_workers %d -> %d "
                    "(cluster CPUs=%.0f, cpus_per_task=%d)",
                    self._max_workers, new_max, available_cpus, cpus_per_task,
                )
                self._max_workers = new_max
        except Exception:
            logger.debug(
                "Auto-scale check failed, keeping max_workers=%d",
                self._max_workers,
            )

    # -- Fan-out helpers ---------------------------------------------------

    def _should_fan_out(self, task: dict) -> bool:
        """Decide whether to fan-out a task into per-symbol sub-tasks."""
        try:
            from backtest_engine.service.scheduler.executor.fan_out import should_fan_out
            return should_fan_out(task, self._engine_config)
        except Exception:
            return False

    def _submit_fan_out(self, task: dict) -> None:
        """Split a multi-symbol task and submit each sub-task."""
        from backtest_engine.service.scheduler.executor.fan_out import split_task

        parent_id = task.get("task_id", "unknown")
        priority = task.get("priority", 5)
        sub_tasks = split_task(task)

        # Check capacity: we need len(sub_tasks) slots.
        available_slots = self._max_workers - len(self._running)
        if len(sub_tasks) > available_slots:
            logger.info(
                "Not enough capacity for fan-out (%d sub-tasks, %d slots), "
                "falling back to single submission for task %s",
                len(sub_tasks), available_slots, parent_id,
            )
            self._submit_single(task)
            return

        # Create the fan-out tracking group.
        sub_ids = [st["task_id"] for st in sub_tasks]
        group = _FanOutGroup(
            parent_task_id=parent_id,
            parent_task=task,
            priority=priority,
            sub_task_ids=sub_ids,
            completed_sub_results={},
        )
        self._fan_out_groups[parent_id] = group
        for sid in sub_ids:
            self._sub_to_parent[sid] = parent_id

        # Submit each sub-task individually.
        for st in sub_tasks:
            self._submit_single(st)

        logger.info(
            "Fan-out task %s into %d sub-tasks: %s",
            parent_id, len(sub_tasks), sub_ids,
        )

    def _handle_sub_result(
        self,
        sub_task_id: str,
        parent_id: str,
        raw: dict,
    ) -> TaskResult | None:
        """Process a completed sub-task result.

        Returns a merged TaskResult when all sub-tasks are done, None otherwise.
        """
        group = self._fan_out_groups.get(parent_id)
        if group is None:
            # Orphaned sub-task; treat as standalone failure.
            return TaskResult(
                task_id=sub_task_id,
                priority=0,
                status=raw.get("status", "FAILED").lower(),
                error=raw.get("error"),
            )

        # Cache the sub-result.
        group.completed_sub_results[sub_task_id] = raw

        # Clean up reverse mapping.
        self._sub_to_parent.pop(sub_task_id, None)

        # Not all sub-tasks complete yet.
        if len(group.completed_sub_results) < len(group.sub_task_ids):
            return None

        # All sub-tasks done — merge results.
        return self._merge_fan_out(group)

    def _merge_fan_out(self, group: _FanOutGroup) -> TaskResult:
        """Merge all sub-task results into a single parent TaskResult."""
        from backtest_engine.service.scheduler.executor.fan_out import merge_results

        elapsed = time.time() - group.start_time
        sub_results = list(group.completed_sub_results.values())

        # Check for any failures.
        failed = [r for r in sub_results if r.get("status", "").upper() == "FAILED"]
        if failed:
            errors = "; ".join(
                f"{r.get('task_id', '?')}: {r.get('error', 'unknown')}"
                for r in failed
            )
            result = TaskResult(
                task_id=group.parent_task_id,
                priority=group.priority,
                status="failed",
                elapsed_seconds=elapsed,
                error=f"Fan-out sub-task failures: {errors}",
            )
        else:
            try:
                merged = merge_results(sub_results, group.parent_task)
                result = TaskResult(
                    task_id=group.parent_task_id,
                    priority=group.priority,
                    status="success",
                    elapsed_seconds=elapsed,
                    extra={"result": merged},
                )
            except Exception as exc:
                logger.exception("Failed to merge fan-out results for %s", group.parent_task_id)
                result = TaskResult(
                    task_id=group.parent_task_id,
                    priority=group.priority,
                    status="failed",
                    elapsed_seconds=elapsed,
                    error=f"Merge failed: {exc}",
                )

        # Clean up group state.
        self._fan_out_groups.pop(group.parent_task_id, None)
        for sid in group.sub_task_ids:
            self._sub_to_parent.pop(sid, None)

        return result
