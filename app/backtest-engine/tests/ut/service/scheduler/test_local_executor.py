"""Unit tests for LocalExecutor."""

from unittest.mock import MagicMock, patch

import pytest

from backtest_engine.service.scheduler.executor.base import RunningTaskInfo, TaskResult
from backtest_engine.service.scheduler.executor.local import LocalExecutor
from backtest_engine.service.scheduler.worker_pool import WorkerInfo, WorkerPool


def _make_pool() -> MagicMock:
    pool = MagicMock(spec=WorkerPool)
    pool.has_capacity.return_value = True
    pool.cleanup_finished.return_value = []
    pool.collect_progress.return_value = []
    pool.get_running.return_value = []
    return pool


def _make_worker_info(task_id: str, priority: int) -> WorkerInfo:
    mock_process = MagicMock()
    mock_process.is_alive.return_value = True
    mock_event = MagicMock()
    mock_queue = MagicMock()
    return WorkerInfo(
        pid=1000,
        process=mock_process,
        task_id=task_id,
        priority=priority,
        preempt_event=mock_event,
        start_time=100.0,
        result_queue=mock_queue,
        progress_queue=mock_queue,
    )


class TestSubmit:
    def test_submit_calls_pool(self):
        pool = _make_pool()
        pool.submit.return_value = _make_worker_info("t1", 5)
        ex = LocalExecutor(pool)

        ex.submit({"task_id": "t1", "priority": 5})

        pool.submit.assert_called_once()
        args = pool.submit.call_args
        assert args[0][0]["task_id"] == "t1"

    def test_submit_stores_preempt_event(self):
        pool = _make_pool()
        pool.submit.return_value = _make_worker_info("t1", 5)
        ex = LocalExecutor(pool)

        ex.submit({"task_id": "t1", "priority": 5})

        assert "t1" in ex._preempt_events


class TestCancel:
    def test_cancel_signals_worker(self):
        pool = _make_pool()
        worker = _make_worker_info("t1", 5)
        pool.get_worker.return_value = worker
        ex = LocalExecutor(pool)

        ex.cancel("t1")

        worker.preempt_event.set.assert_called_once()

    def test_cancel_falls_back_to_stored_event(self):
        pool = _make_pool()
        pool.get_worker.return_value = None
        pool.submit.return_value = _make_worker_info("t1", 5)
        ex = LocalExecutor(pool)
        ex.submit({"task_id": "t1", "priority": 5})

        # Replace the real multiprocessing.Event with a mock for assertion.
        mock_event = MagicMock()
        ex._preempt_events["t1"] = mock_event

        ex.cancel("t1")

        mock_event.set.assert_called_once()

    def test_cancel_unknown_task_is_noop(self):
        pool = _make_pool()
        pool.get_worker.return_value = None
        ex = LocalExecutor(pool)

        ex.cancel("unknown")  # should not raise


class TestHasCapacity:
    def test_delegates_to_pool(self):
        pool = _make_pool()
        pool.has_capacity.return_value = False
        ex = LocalExecutor(pool)

        assert ex.has_capacity() is False
        pool.has_capacity.assert_called_once()


class TestGetRunningTasks:
    def test_returns_running_task_infos(self):
        pool = _make_pool()
        pool.get_running.return_value = [
            _make_worker_info("t1", 1),
            _make_worker_info("t2", 5),
        ]
        ex = LocalExecutor(pool)

        result = ex.get_running_tasks()

        assert len(result) == 2
        assert all(isinstance(r, RunningTaskInfo) for r in result)
        assert result[0].task_id == "t1"
        assert result[0].priority == 1


class TestCollectResults:
    def test_converts_raw_results(self):
        pool = _make_pool()
        pool.cleanup_finished.return_value = [
            {
                "task_id": "t1",
                "status": "success",
                "elapsed_seconds": 10.5,
                "worker_pid": 1234,
                "priority": 5,
            },
        ]
        ex = LocalExecutor(pool)

        results = ex.collect_results()

        assert len(results) == 1
        assert isinstance(results[0], TaskResult)
        assert results[0].task_id == "t1"
        assert results[0].status == "success"
        assert results[0].elapsed_seconds == 10.5

    def test_normalises_completed_to_success(self):
        pool = _make_pool()
        pool.cleanup_finished.return_value = [
            {"task_id": "t1", "status": "completed", "priority": 5},
        ]
        ex = LocalExecutor(pool)

        results = ex.collect_results()

        assert results[0].status == "success"

    def test_normalises_uppercase_status(self):
        pool = _make_pool()
        pool.cleanup_finished.return_value = [
            {"task_id": "t1", "status": "FAILED", "priority": 5},
        ]
        ex = LocalExecutor(pool)

        results = ex.collect_results()

        assert results[0].status == "failed"

    def test_empty_results(self):
        pool = _make_pool()
        pool.cleanup_finished.return_value = []
        ex = LocalExecutor(pool)

        assert ex.collect_results() == []


class TestCollectProgress:
    def test_delegates_to_pool(self):
        pool = _make_pool()
        pool.collect_progress.return_value = [{"task_id": "t1", "current": 10, "total": 100}]
        ex = LocalExecutor(pool)

        result = ex.collect_progress()

        assert len(result) == 1
        assert result[0]["task_id"] == "t1"


class TestShutdown:
    def test_calls_pool_methods(self):
        pool = _make_pool()
        ex = LocalExecutor(pool)

        ex.shutdown()

        pool.signal_all_stop.assert_called_once()
        pool.join_all.assert_called_once_with(timeout=15.0)
