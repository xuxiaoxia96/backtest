"""Unit tests for RayExecutor.

All Ray imports are mocked so these tests run without a Ray installation.
Tests cover: resource config, progress reporting, DataManager integration,
Placement Group lifecycle, fan-out submit/merge/cancel, actor pool,
data prefetch, streaming progress, and auto-scaling.
"""

import time
from collections import deque
from unittest.mock import MagicMock, patch, call

import pytest

# ---------------------------------------------------------------------------
# Module-level patch: mock `ray` before RayExecutor is imported.
# ---------------------------------------------------------------------------

import sys
import types

# Get or create the fake ray module (may already exist from other test files).
if "ray" in sys.modules:
    _fake_ray = sys.modules["ray"]
else:
    _fake_ray = types.ModuleType("ray")
    sys.modules["ray"] = _fake_ray

# Ensure all required attributes are present.
if not hasattr(_fake_ray, "remote") or not callable(getattr(_fake_ray, "remote", None)):
    _fake_ray.remote = lambda *a, **kw: (lambda cls: cls)
_fake_ray.wait = MagicMock(return_value=([], []))
_fake_ray.get = MagicMock(return_value={})
_fake_ray.kill = MagicMock()
_fake_ray.put = MagicMock(return_value=MagicMock())
_fake_ray.cluster_resources = MagicMock(return_value={"CPU": 8})

# ray.util stub
if "ray.util" in sys.modules:
    _fake_ray_util = sys.modules["ray.util"]
else:
    _fake_ray_util = types.ModuleType("ray.util")
    sys.modules["ray.util"] = _fake_ray_util
_fake_ray_util.placement_group = MagicMock()
_fake_ray_util.remove_placement_group = MagicMock()
_fake_ray.util = _fake_ray_util

# ray.util.scheduling_strategies stub
if "ray.util.scheduling_strategies" not in sys.modules:
    _fake_scheduling = types.ModuleType("ray.util.scheduling_strategies")
    _fake_scheduling.PlacementGroupSchedulingStrategy = MagicMock()
    sys.modules["ray.util.scheduling_strategies"] = _fake_scheduling

# Stub ray_worker so its @ray.remote decorator doesn't fail.
_fake_worker_mod = types.ModuleType(
    "backtest_engine.service.scheduler.executor.ray_worker"
)


class _FakeActor:
    """Minimal stand-in for BacktestRunnerActor (pooled interface).

    __init__ signature matches the new pooled actor contract:
    (engine_config, progress_actor=None).  Per-task params are passed
    to run(task_config, data_ref).
    """

    def __init__(self, engine_config, progress_actor=None):
        self.engine_config = engine_config
        self.progress_actor = progress_actor
        self.cancel = MagicMock()
        self.run = MagicMock()
        self.get_progress = MagicMock()

    @classmethod
    def remote(cls, engine_config, progress_actor=None):
        inst = cls(engine_config, progress_actor)
        return inst

    @classmethod
    def options(cls, **kwargs):
        """Support .options(...).remote(...) call chain."""
        return cls


_fake_worker_mod.BacktestRunnerActor = _FakeActor
_fake_worker_mod.create_runner_actor_class = MagicMock(return_value=_FakeActor)
sys.modules["backtest_engine.service.scheduler.executor.ray_worker"] = _fake_worker_mod

# Stub data_manager module
_fake_dm_mod = types.ModuleType(
    "backtest_engine.service.scheduler.executor.data_manager"
)
_fake_dm_mod.DataManagerActor = MagicMock()
sys.modules["backtest_engine.service.scheduler.executor.data_manager"] = _fake_dm_mod

# Stub fan_out module for controlled testing
_fake_fan_out_mod = types.ModuleType(
    "backtest_engine.service.scheduler.executor.fan_out"
)
_fake_fan_out_mod.should_fan_out = MagicMock(return_value=False)
_fake_fan_out_mod.split_task = MagicMock(return_value=[])
_fake_fan_out_mod.merge_results = MagicMock(return_value={"merged": True})
sys.modules["backtest_engine.service.scheduler.executor.fan_out"] = _fake_fan_out_mod

# NOTE: We do NOT stub progress_actor module here.  _init_progress_actor()
# will catch the ImportError and set self._progress_actor = None, which keeps
# existing tests that rely on the pull-based progress model unchanged.

from backtest_engine.service.scheduler.executor.ray_executor import (  # noqa: E402
    RayExecutor,
    _RayTask,
    _FanOutGroup,
)
from backtest_engine.service.scheduler.executor.base import (  # noqa: E402
    RunningTaskInfo,
    TaskResult,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_executor(max_workers: int = 2, ray_config: dict | None = None) -> RayExecutor:
    return RayExecutor(
        max_workers=max_workers,
        engine_config={},
        ray_config=ray_config or {},
    )


def _make_ray_task(task_id: str, priority: int, result_ref=None) -> _RayTask:
    actor = MagicMock()
    actor.cancel = MagicMock()
    actor.get_progress = MagicMock()
    if result_ref is None:
        result_ref = MagicMock()
    return _RayTask(
        task_id=task_id,
        actor=actor,
        result_ref=result_ref,
        priority=priority,
        start_time=time.time(),
    )


# ---------------------------------------------------------------------------
# Feature 2: Resource management + fault tolerance
# ---------------------------------------------------------------------------


class TestResourceConfig:
    def test_create_runner_actor_class_called_with_ray_config(self):
        cfg = {"num_cpus_per_task": 2, "max_restarts": 5}
        _fake_worker_mod.create_runner_actor_class.reset_mock()
        ex = _make_executor(ray_config=cfg)
        _fake_worker_mod.create_runner_actor_class.assert_called_once_with(cfg)

    def test_default_ray_config_empty_dict(self):
        _fake_worker_mod.create_runner_actor_class.reset_mock()
        ex = _make_executor()
        _fake_worker_mod.create_runner_actor_class.assert_called_once_with({})

    def test_submit_uses_actor_class(self):
        ex = _make_executor()
        ex.submit({"task_id": "t1", "priority": 1})
        assert "t1" in ex._running


# ---------------------------------------------------------------------------
# has_capacity
# ---------------------------------------------------------------------------


class TestCapacity:
    def test_empty_has_capacity(self):
        ex = _make_executor()
        assert ex.has_capacity() is True

    def test_full_no_capacity(self):
        ex = _make_executor(max_workers=2)
        ex._running["t1"] = _make_ray_task("t1", 5)
        ex._running["t2"] = _make_ray_task("t2", 5)
        assert ex.has_capacity() is False

    def test_one_slot_remaining(self):
        ex = _make_executor(max_workers=2)
        ex._running["t1"] = _make_ray_task("t1", 5)
        assert ex.has_capacity() is True


# ---------------------------------------------------------------------------
# submit
# ---------------------------------------------------------------------------


class TestSubmit:
    def test_submit_tracks_running_task(self):
        ex = _make_executor()
        ex.submit({"task_id": "t1", "priority": 1})
        assert "t1" in ex._running


# ---------------------------------------------------------------------------
# cancel
# ---------------------------------------------------------------------------


class TestCancel:
    def test_cancel_signals_actor(self):
        ex = _make_executor()
        rt = _make_ray_task("t1", 5)
        ex._running["t1"] = rt

        ex.cancel("t1")

        rt.actor.cancel.remote.assert_called_once()

    def test_cancel_unknown_task_is_noop(self):
        ex = _make_executor()
        ex.cancel("unknown")  # should not raise

    def test_cancel_fan_out_parent_cancels_all_subs(self):
        ex = _make_executor(max_workers=4)

        # Set up a fan-out group with 2 sub-tasks.
        rt1 = _make_ray_task("p1__sub_A", 5)
        rt2 = _make_ray_task("p1__sub_B", 5)
        ex._running["p1__sub_A"] = rt1
        ex._running["p1__sub_B"] = rt2
        ex._fan_out_groups["p1"] = _FanOutGroup(
            parent_task_id="p1",
            parent_task={},
            priority=5,
            sub_task_ids=["p1__sub_A", "p1__sub_B"],
            completed_sub_results={},
        )

        ex.cancel("p1")

        rt1.actor.cancel.remote.assert_called_once()
        rt2.actor.cancel.remote.assert_called_once()


# ---------------------------------------------------------------------------
# get_running_tasks
# ---------------------------------------------------------------------------


class TestGetRunningTasks:
    def test_returns_info(self):
        ex = _make_executor()
        ex._running["t1"] = _make_ray_task("t1", 3)

        tasks = ex.get_running_tasks()

        assert len(tasks) == 1
        assert isinstance(tasks[0], RunningTaskInfo)
        assert tasks[0].task_id == "t1"
        assert tasks[0].priority == 3


# ---------------------------------------------------------------------------
# collect_results
# ---------------------------------------------------------------------------


class TestCollectResults:
    def test_empty_running_returns_empty(self):
        ex = _make_executor()
        assert ex.collect_results() == []

    def test_done_ref_returns_task_result(self):
        ex = _make_executor()
        ref = MagicMock()
        rt = _make_ray_task("t1", 5, result_ref=ref)
        ex._running["t1"] = rt

        _fake_ray.wait.return_value = ([ref], [])
        _fake_ray.get.return_value = {"status": "SUCCESS", "result": {}}

        results = ex.collect_results()

        assert len(results) == 1
        assert isinstance(results[0], TaskResult)
        assert results[0].task_id == "t1"
        assert results[0].status == "success"
        assert "t1" not in ex._running

    def test_failed_result(self):
        ex = _make_executor()
        ref = MagicMock()
        rt = _make_ray_task("t1", 5, result_ref=ref)
        ex._running["t1"] = rt

        _fake_ray.wait.return_value = ([ref], [])
        _fake_ray.get.return_value = {"status": "FAILED", "error": "oops"}

        results = ex.collect_results()

        assert results[0].status == "failed"
        assert results[0].error == "oops"

    def test_preempted_includes_checkpoint(self):
        ex = _make_executor()
        ref = MagicMock()
        rt = _make_ray_task("t1", 5, result_ref=ref)
        ex._running["t1"] = rt

        chk = {"bar_index": 42, "account_state": {}, "data_info": {}}
        _fake_ray.wait.return_value = ([ref], [])
        _fake_ray.get.return_value = {"status": "PREEMPTED", "checkpoint": chk}

        results = ex.collect_results()

        assert results[0].status == "preempted"
        assert results[0].checkpoint == chk

    def test_no_done_refs_returns_empty(self):
        ex = _make_executor()
        ex._running["t1"] = _make_ray_task("t1", 5)
        _fake_ray.wait.return_value = ([], [ex._running["t1"].result_ref])

        assert ex.collect_results() == []
        assert "t1" in ex._running


# ---------------------------------------------------------------------------
# Feature 3: collect_progress (pull-based fallback)
# ---------------------------------------------------------------------------


class TestCollectProgress:
    def test_empty_returns_empty(self):
        ex = _make_executor()
        assert ex.collect_progress() == []

    def test_returns_progress_from_actors(self):
        ex = _make_executor()
        rt = _make_ray_task("t1", 5)
        ex._running["t1"] = rt

        progress_ref = MagicMock()
        rt.actor.get_progress.remote.return_value = progress_ref

        _fake_ray.wait.return_value = ([progress_ref], [])
        _fake_ray.get.return_value = {"task_id": "t1", "current": 50, "total": 100}

        progress = ex.collect_progress()

        assert len(progress) == 1
        assert progress[0]["task_id"] == "t1"
        assert progress[0]["current"] == 50
        assert progress[0]["total"] == 100

    def test_skips_zero_total_progress(self):
        ex = _make_executor()
        rt = _make_ray_task("t1", 5)
        ex._running["t1"] = rt

        progress_ref = MagicMock()
        rt.actor.get_progress.remote.return_value = progress_ref

        _fake_ray.wait.return_value = ([progress_ref], [])
        _fake_ray.get.return_value = {"task_id": "t1", "current": 0, "total": 0}

        progress = ex.collect_progress()
        assert len(progress) == 0

    def test_progress_handles_wait_failure(self):
        ex = _make_executor()
        rt = _make_ray_task("t1", 5)
        ex._running["t1"] = rt

        progress_ref = MagicMock()
        rt.actor.get_progress.remote.return_value = progress_ref

        _fake_ray.wait.side_effect = RuntimeError("wait failed")

        progress = ex.collect_progress()
        assert progress == []

        # Reset side_effect
        _fake_ray.wait.side_effect = None


# ---------------------------------------------------------------------------
# Feature 1: DataManager integration
# ---------------------------------------------------------------------------


class TestDataManagerIntegration:
    def test_data_manager_not_created_when_disabled(self):
        ex = _make_executor(ray_config={"enable_data_cache": False})
        assert ex._data_manager is None

    def test_data_ref_is_none_without_data_manager(self):
        ex = _make_executor()
        ref = ex._get_data_ref({"codes": ["600519"], "start_date": "2020-01-01", "end_date": "2020-12-31"})
        assert ref is None


# ---------------------------------------------------------------------------
# Feature 5: Placement Group
# ---------------------------------------------------------------------------


class TestPlacementGroup:
    def test_no_pg_by_default(self):
        ex = _make_executor()
        assert ex._placement_group is None

    def test_pg_not_created_when_disabled(self):
        ex = _make_executor(ray_config={"placement_group": {"enabled": False}})
        assert ex._placement_group is None

    def test_shutdown_cleans_up_pg(self):
        ex = _make_executor()
        fake_pg = MagicMock()
        ex._placement_group = fake_pg
        ex.collect_results = MagicMock(return_value=[])
        _fake_ray.wait.return_value = ([], [])

        ex.shutdown()

        _fake_ray_util.remove_placement_group.assert_called_with(fake_pg)
        assert ex._placement_group is None


# ---------------------------------------------------------------------------
# Feature 4: Fan-out
# ---------------------------------------------------------------------------


class TestFanOut:
    def test_fan_out_submits_sub_tasks(self):
        ex = _make_executor(max_workers=4)

        sub_tasks = [
            {"task_id": "p1__sub_A", "priority": 5, "codes": ["A"]},
            {"task_id": "p1__sub_B", "priority": 5, "codes": ["B"]},
        ]
        _fake_fan_out_mod.should_fan_out.return_value = True
        _fake_fan_out_mod.split_task.return_value = sub_tasks

        ex.submit({"task_id": "p1", "priority": 5, "codes": ["A", "B"]})

        assert "p1__sub_A" in ex._running
        assert "p1__sub_B" in ex._running
        assert "p1" in ex._fan_out_groups
        assert len(ex._fan_out_groups["p1"].sub_task_ids) == 2

        # Reset
        _fake_fan_out_mod.should_fan_out.return_value = False

    def test_fan_out_fallback_on_insufficient_capacity(self):
        ex = _make_executor(max_workers=2)
        # Fill up 1 slot
        ex._running["existing"] = _make_ray_task("existing", 5)

        sub_tasks = [
            {"task_id": "p1__sub_A", "priority": 5, "codes": ["A"]},
            {"task_id": "p1__sub_B", "priority": 5, "codes": ["B"]},
        ]
        _fake_fan_out_mod.should_fan_out.return_value = True
        _fake_fan_out_mod.split_task.return_value = sub_tasks

        ex.submit({"task_id": "p1", "priority": 5, "codes": ["A", "B"]})

        # Should fall back to single submission since 2 sub-tasks > 1 available slot
        assert "p1" in ex._running
        assert "p1" not in ex._fan_out_groups

        # Reset
        _fake_fan_out_mod.should_fan_out.return_value = False

    def test_fan_out_merge_on_all_complete(self):
        ex = _make_executor(max_workers=4)

        # Set up a fan-out group.
        group = _FanOutGroup(
            parent_task_id="p1",
            parent_task={"task_id": "p1", "codes": ["A", "B"], "priority": 5},
            priority=5,
            sub_task_ids=["p1__sub_A", "p1__sub_B"],
            completed_sub_results={},
        )
        ex._fan_out_groups["p1"] = group
        ex._sub_to_parent["p1__sub_A"] = "p1"
        ex._sub_to_parent["p1__sub_B"] = "p1"

        # Set up running sub-tasks.
        ref_a = MagicMock()
        ref_b = MagicMock()
        ex._running["p1__sub_A"] = _make_ray_task("p1__sub_A", 5, result_ref=ref_a)
        ex._running["p1__sub_B"] = _make_ray_task("p1__sub_B", 5, result_ref=ref_b)

        # Complete sub A first.
        _fake_ray.wait.return_value = ([ref_a], [ref_b])
        _fake_ray.get.return_value = {"status": "SUCCESS", "result": {"equity_curve": []}}

        results = ex.collect_results()
        assert len(results) == 0  # not all subs complete yet

        # Complete sub B.
        _fake_ray.wait.return_value = ([ref_b], [])
        _fake_ray.get.return_value = {"status": "SUCCESS", "result": {"equity_curve": []}}

        results = ex.collect_results()
        assert len(results) == 1
        assert results[0].task_id == "p1"
        assert results[0].status == "success"

        # Group should be cleaned up.
        assert "p1" not in ex._fan_out_groups

    def test_fan_out_reports_failure_on_sub_failure(self):
        ex = _make_executor(max_workers=4)

        group = _FanOutGroup(
            parent_task_id="p1",
            parent_task={"task_id": "p1", "codes": ["A", "B"], "priority": 5},
            priority=5,
            sub_task_ids=["p1__sub_A", "p1__sub_B"],
            completed_sub_results={},
        )
        ex._fan_out_groups["p1"] = group
        ex._sub_to_parent["p1__sub_A"] = "p1"
        ex._sub_to_parent["p1__sub_B"] = "p1"

        ref_a = MagicMock()
        ref_b = MagicMock()
        ex._running["p1__sub_A"] = _make_ray_task("p1__sub_A", 5, result_ref=ref_a)
        ex._running["p1__sub_B"] = _make_ray_task("p1__sub_B", 5, result_ref=ref_b)

        # Both complete at once, sub_A fails.
        _fake_ray.wait.return_value = ([ref_a, ref_b], [])

        call_count = [0]
        def fake_get(ref, **kwargs):
            call_count[0] += 1
            if call_count[0] == 1:
                return {"status": "FAILED", "error": "boom", "task_id": "p1__sub_A"}
            return {"status": "SUCCESS", "result": {}, "task_id": "p1__sub_B"}

        _fake_ray.get.side_effect = fake_get

        results = ex.collect_results()

        # Should get a single merged failure result for the parent.
        assert len(results) == 1
        assert results[0].task_id == "p1"
        assert results[0].status == "failed"
        assert "boom" in results[0].error

        # Reset
        _fake_ray.get.side_effect = None


# ---------------------------------------------------------------------------
# shutdown
# ---------------------------------------------------------------------------


class TestShutdown:
    def test_shutdown_cancels_actors(self):
        ex = _make_executor()
        rt1 = _make_ray_task("t1", 5)
        rt2 = _make_ray_task("t2", 3)
        ex._running["t1"] = rt1
        ex._running["t2"] = rt2

        # Prevent the wait loop from blocking
        ex.collect_results = MagicMock(return_value=[])
        _fake_ray.wait.return_value = ([], [])

        ex.shutdown()

        rt1.actor.cancel.remote.assert_called_once()
        rt2.actor.cancel.remote.assert_called_once()

    def test_shutdown_clears_running(self):
        ex = _make_executor()
        ex._running["t1"] = _make_ray_task("t1", 5)
        ex.collect_results = MagicMock(return_value=[])
        _fake_ray.wait.return_value = ([], [])

        ex.shutdown()

        assert len(ex._running) == 0

    def test_shutdown_kills_data_manager(self):
        ex = _make_executor()
        fake_dm = MagicMock()
        ex._data_manager = fake_dm
        ex.collect_results = MagicMock(return_value=[])
        _fake_ray.wait.return_value = ([], [])

        ex.shutdown()

        _fake_ray.kill.assert_any_call(fake_dm)
        assert ex._data_manager is None

    def test_shutdown_clears_fan_out_state(self):
        ex = _make_executor()
        ex._fan_out_groups["p1"] = _FanOutGroup(
            parent_task_id="p1",
            parent_task={},
            priority=5,
            sub_task_ids=[],
            completed_sub_results={},
        )
        ex._sub_to_parent["sub1"] = "p1"
        ex.collect_results = MagicMock(return_value=[])
        _fake_ray.wait.return_value = ([], [])

        ex.shutdown()

        assert len(ex._fan_out_groups) == 0
        assert len(ex._sub_to_parent) == 0


# ===========================================================================
# P0-1: Actor Pool
# ===========================================================================


class TestActorPool:
    def test_actor_returned_to_pool_after_completion(self):
        """Completed task's actor is placed back in _idle_actors."""
        ex = _make_executor()
        ex.submit({"task_id": "t1", "priority": 1})
        rt = ex._running["t1"]
        actor = rt.actor

        # Simulate task completion.
        _fake_ray.wait.return_value = ([rt.result_ref], [])
        _fake_ray.get.return_value = {"status": "SUCCESS", "result": {}}

        ex.collect_results()

        assert actor in ex._idle_actors
        assert "t1" not in ex._running

    def test_idle_actor_reused_on_next_submit(self):
        """An idle actor is dequeued instead of creating a new one."""
        ex = _make_executor()
        sentinel_actor = MagicMock()
        sentinel_actor.run = MagicMock()
        ex._idle_actors.append(sentinel_actor)

        ex.submit({"task_id": "t2", "priority": 3})

        # The actor used should be our sentinel.
        rt = ex._running["t2"]
        assert rt.actor is sentinel_actor

    def test_new_actor_created_when_pool_empty(self):
        """With an empty pool, _acquire_actor creates a new _FakeActor."""
        ex = _make_executor()
        assert len(ex._idle_actors) == 0

        ex.submit({"task_id": "t1", "priority": 1})

        assert "t1" in ex._running
        # Actor should be a _FakeActor instance.
        assert isinstance(ex._running["t1"].actor, _FakeActor)

    def test_shutdown_kills_idle_actors(self):
        """shutdown() empties and kills all idle pooled actors."""
        ex = _make_executor()
        actor1 = MagicMock()
        actor2 = MagicMock()
        ex._idle_actors.append(actor1)
        ex._idle_actors.append(actor2)
        ex.collect_results = MagicMock(return_value=[])
        _fake_ray.wait.return_value = ([], [])
        _fake_ray.kill.reset_mock()

        ex.shutdown()

        assert len(ex._idle_actors) == 0
        _fake_ray.kill.assert_any_call(actor1)
        _fake_ray.kill.assert_any_call(actor2)

    def test_pool_size_capped_at_max_workers(self):
        """Excess actors beyond max_workers are killed, not pooled."""
        ex = _make_executor(max_workers=1)

        # Already 1 in pool.
        existing = MagicMock()
        ex._idle_actors.append(existing)

        # Try to release another.
        extra = MagicMock()
        _fake_ray.kill.reset_mock()
        ex._release_actor(extra)

        assert len(ex._idle_actors) == 1
        _fake_ray.kill.assert_called_once_with(extra)


# ===========================================================================
# P0-2: Data Prefetch Pipeline
# ===========================================================================


class TestDataPrefetch:
    def test_get_data_ref_returns_future_not_resolved(self):
        """_get_data_ref returns the raw ObjectRef from DataManager, no ray.get."""
        ex = _make_executor()
        fake_dm = MagicMock()
        future = MagicMock(name="unresolved_future")
        fake_dm.get_or_load.remote.return_value = future
        ex._data_manager = fake_dm

        ref = ex._get_data_ref({
            "codes": ["600519"],
            "start_date": "2020-01-01",
            "end_date": "2020-12-31",
        })

        assert ref is future
        fake_dm.get_or_load.remote.assert_called_once_with(
            ["600519"], "2020-01-01", "2020-12-31",
        )

    def test_submit_passes_future_to_actor_run(self):
        """submit() passes the data future to actor.run.remote()."""
        ex = _make_executor()
        fake_dm = MagicMock()
        future = MagicMock(name="data_future")
        fake_dm.get_or_load.remote.return_value = future
        ex._data_manager = fake_dm

        ex.submit({
            "task_id": "t1",
            "priority": 1,
            "codes": ["600519"],
            "start_date": "2020-01-01",
            "end_date": "2020-12-31",
        })

        rt = ex._running["t1"]
        rt.actor.run.remote.assert_called_once()
        args, kwargs = rt.actor.run.remote.call_args
        # Second arg (or data_ref keyword) should be the future.
        task_arg = args[0] if args else kwargs.get("task_config")
        data_arg = args[1] if len(args) > 1 else kwargs.get("data_ref")
        assert data_arg is future

    def test_get_data_ref_none_when_codes_missing(self):
        """Returns None if task has no codes."""
        ex = _make_executor()
        ex._data_manager = MagicMock()

        ref = ex._get_data_ref({"start_date": "2020-01-01", "end_date": "2020-12-31"})
        assert ref is None

    def test_get_data_ref_none_when_dates_missing(self):
        """Returns None if task has no start_date/end_date."""
        ex = _make_executor()
        ex._data_manager = MagicMock()

        ref = ex._get_data_ref({"codes": ["600519"]})
        assert ref is None


# ===========================================================================
# P1-2: Streaming Progress (push model)
# ===========================================================================


class TestStreamingProgress:
    def test_progress_actor_none_by_default(self):
        """Without the progress_actor module stub, _progress_actor is None."""
        ex = _make_executor()
        assert ex._progress_actor is None

    def test_collect_progress_drains_progress_actor(self):
        """When progress_actor is set, collect_progress drains it."""
        ex = _make_executor()
        fake_pa = MagicMock()
        drain_ref = MagicMock()
        fake_pa.drain.remote.return_value = drain_ref
        ex._progress_actor = fake_pa
        ex._running["t1"] = _make_ray_task("t1", 5)

        expected_updates = [
            {"task_id": "t1", "current": 50, "total": 100},
        ]
        _fake_ray.get.return_value = expected_updates

        progress = ex.collect_progress()

        assert progress == expected_updates
        fake_pa.drain.remote.assert_called_once()

    def test_collect_progress_fallback_to_pull(self):
        """When progress_actor drain fails, falls back to pull model."""
        ex = _make_executor()
        fake_pa = MagicMock()
        fake_pa.drain.remote.side_effect = RuntimeError("actor down")
        ex._progress_actor = fake_pa

        rt = _make_ray_task("t1", 5)
        ex._running["t1"] = rt

        progress_ref = MagicMock()
        rt.actor.get_progress.remote.return_value = progress_ref

        _fake_ray.wait.return_value = ([progress_ref], [])
        _fake_ray.get.return_value = {"task_id": "t1", "current": 10, "total": 200}

        progress = ex.collect_progress()

        assert len(progress) == 1
        assert progress[0]["current"] == 10

    def test_collect_progress_fallback_when_drain_empty(self):
        """When drain returns empty list, falls back to pull model."""
        ex = _make_executor()
        fake_pa = MagicMock()
        drain_ref = MagicMock()
        fake_pa.drain.remote.return_value = drain_ref
        ex._progress_actor = fake_pa

        rt = _make_ray_task("t1", 5)
        ex._running["t1"] = rt
        progress_ref = MagicMock()
        rt.actor.get_progress.remote.return_value = progress_ref

        # First call: drain returns empty, so falls through to pull.
        call_count = [0]
        def _get_side_effect(ref, **kwargs):
            call_count[0] += 1
            if call_count[0] == 1:
                return []  # drain result (empty)
            return {"task_id": "t1", "current": 5, "total": 50}

        _fake_ray.get.side_effect = _get_side_effect
        _fake_ray.wait.return_value = ([progress_ref], [])

        progress = ex.collect_progress()

        assert len(progress) == 1
        assert progress[0]["current"] == 5

        # Reset
        _fake_ray.get.side_effect = None

    def test_shutdown_kills_progress_actor(self):
        """shutdown() kills the progress actor."""
        ex = _make_executor()
        fake_pa = MagicMock()
        ex._progress_actor = fake_pa
        ex.collect_results = MagicMock(return_value=[])
        _fake_ray.wait.return_value = ([], [])
        _fake_ray.kill.reset_mock()

        ex.shutdown()

        _fake_ray.kill.assert_any_call(fake_pa)
        assert ex._progress_actor is None


# ===========================================================================
# P1-1: Auto-scaling
# ===========================================================================


class TestAutoScale:
    def test_autoscale_disabled_by_default(self):
        ex = _make_executor()
        assert ex._autoscale_enabled is False
        # max_workers unchanged after has_capacity.
        ex.has_capacity()
        assert ex._max_workers == 2

    def test_autoscale_adjusts_max_workers(self):
        ex = _make_executor(
            max_workers=8,
            ray_config={"autoscale": {"enabled": True, "interval_seconds": 0}},
        )

        _fake_ray.cluster_resources.return_value = {"CPU": 4}

        ex.has_capacity()

        assert ex._max_workers == 4

    def test_autoscale_never_exceeds_configured_max(self):
        ex = _make_executor(
            max_workers=3,
            ray_config={"autoscale": {"enabled": True, "interval_seconds": 0}},
        )

        _fake_ray.cluster_resources.return_value = {"CPU": 100}

        ex.has_capacity()

        assert ex._max_workers == 3  # clamped to configured max

    def test_autoscale_minimum_is_one(self):
        ex = _make_executor(
            max_workers=10,
            ray_config={"autoscale": {"enabled": True, "interval_seconds": 0}},
        )

        _fake_ray.cluster_resources.return_value = {"CPU": 0}

        ex.has_capacity()

        assert ex._max_workers == 1  # never goes below 1

    def test_autoscale_respects_interval(self):
        ex = _make_executor(
            max_workers=8,
            ray_config={"autoscale": {"enabled": True, "interval_seconds": 60}},
        )

        _fake_ray.cluster_resources.return_value = {"CPU": 2}

        # First call triggers check.
        ex._last_autoscale_check = 0.0
        ex.has_capacity()
        assert ex._max_workers == 2

        # Second call within interval — should NOT re-check.
        _fake_ray.cluster_resources.return_value = {"CPU": 6}
        ex.has_capacity()
        assert ex._max_workers == 2  # unchanged

    def test_autoscale_handles_failure(self):
        ex = _make_executor(
            max_workers=4,
            ray_config={"autoscale": {"enabled": True, "interval_seconds": 0}},
        )

        _fake_ray.cluster_resources.side_effect = RuntimeError("cluster down")

        ex.has_capacity()

        # max_workers should be unchanged on failure.
        assert ex._max_workers == 4

        # Reset
        _fake_ray.cluster_resources.side_effect = None

    def test_autoscale_with_cpus_per_task(self):
        """When cpus_per_task > 1, capacity calculation accounts for it."""
        ex = _make_executor(
            max_workers=10,
            ray_config={
                "num_cpus_per_task": 2,
                "autoscale": {"enabled": True, "interval_seconds": 0},
            },
        )

        _fake_ray.cluster_resources.return_value = {"CPU": 6}

        ex.has_capacity()

        # 6 CPUs / 2 per task = 3 workers.
        assert ex._max_workers == 3
