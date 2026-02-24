"""Unit tests for ProgressActor.

All Ray imports are mocked so these tests run without a Ray installation.
Tests the underlying logic of the actor class directly (not via Ray).
"""

import sys
import types

# ---------------------------------------------------------------------------
# Module-level patch: mock `ray` before ProgressActor is imported.
# ---------------------------------------------------------------------------

# Get or create the fake ray module (may already exist from other test files).
if "ray" in sys.modules:
    _fake_ray = sys.modules["ray"]
else:
    _fake_ray = types.ModuleType("ray")
    sys.modules["ray"] = _fake_ray

# Ensure all required attributes are present.
if not hasattr(_fake_ray, "remote") or not callable(getattr(_fake_ray, "remote", None)):
    _fake_ray.remote = lambda *a, **kw: (lambda cls: cls)

from backtest_engine.service.scheduler.executor.progress_actor import (  # noqa: E402
    ProgressActor,
)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestProgressActor:
    def test_report_accumulates(self):
        pa = ProgressActor()

        pa.report("t1", 10, 100)
        pa.report("t2", 20, 200)

        updates = pa.drain()
        assert len(updates) == 2
        assert updates[0] == {"task_id": "t1", "current": 10, "total": 100}
        assert updates[1] == {"task_id": "t2", "current": 20, "total": 200}

    def test_drain_returns_all_and_clears(self):
        pa = ProgressActor()

        pa.report("t1", 5, 50)
        pa.report("t1", 10, 50)

        first = pa.drain()
        assert len(first) == 2

        second = pa.drain()
        assert len(second) == 0

    def test_drain_empty(self):
        pa = ProgressActor()

        updates = pa.drain()
        assert updates == []

    def test_report_after_drain_independent(self):
        pa = ProgressActor()

        pa.report("t1", 1, 10)
        pa.drain()

        pa.report("t2", 5, 50)
        updates = pa.drain()

        assert len(updates) == 1
        assert updates[0]["task_id"] == "t2"
        assert updates[0]["current"] == 5

    def test_multiple_tasks_interleaved(self):
        pa = ProgressActor()

        pa.report("t1", 1, 100)
        pa.report("t2", 1, 200)
        pa.report("t1", 2, 100)
        pa.report("t2", 2, 200)

        updates = pa.drain()
        assert len(updates) == 4
        task_ids = [u["task_id"] for u in updates]
        assert task_ids == ["t1", "t2", "t1", "t2"]
