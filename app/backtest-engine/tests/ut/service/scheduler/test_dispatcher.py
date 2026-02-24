"""Unit tests for the unified Dispatcher.

Uses a MagicMock(spec=ExecutorBackend) to verify scheduling logic
independently of any concrete executor implementation.
"""

import heapq
import json
import time
from unittest.mock import MagicMock, call, patch

import pytest

from backtest_engine.service.scheduler.dispatcher import (
    CANCEL_TOPIC,
    PRIORITY_TOPICS,
    RESULT_TOPIC,
    TOPIC_PRIORITY,
    Dispatcher,
)
from backtest_engine.service.scheduler.executor.base import (
    ExecutorBackend,
    RunningTaskInfo,
    TaskResult,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_message(topic: str, payload: dict, key: str = "t1") -> MagicMock:
    msg = MagicMock()
    msg.topic = topic
    msg.value = json.dumps(payload).encode()
    msg.key = key
    return msg


def _make_dispatcher(**kwargs) -> Dispatcher:
    """Build a Dispatcher with all external dependencies mocked."""
    consumer = MagicMock()
    producer = MagicMock()
    state_manager = MagicMock()
    checkpoint_manager = MagicMock()
    checkpoint_manager.load.return_value = None

    executor = MagicMock(spec=ExecutorBackend)
    executor.has_capacity.return_value = True
    executor.get_running_tasks.return_value = []
    executor.collect_results.return_value = []
    executor.collect_progress.return_value = []

    config = {
        "scheduler": {"id": "test-scheduler"},
    }
    config.update(kwargs.get("config_overrides", {}))

    d = Dispatcher(
        consumer=consumer,
        producer=producer,
        executor=executor,
        config=config,
        state_manager=state_manager,
        checkpoint_manager=checkpoint_manager,
    )
    return d


# ---------------------------------------------------------------------------
# _poll_new_tasks
# ---------------------------------------------------------------------------


class TestPollNewTasks:
    def test_enqueues_task_from_high_topic(self):
        d = _make_dispatcher()
        task = {"task_id": "t1", "strategy": "sma"}
        msg = _make_message("backtest.tasks.high", task)

        d._consumer.poll.side_effect = [msg, None, None, None]

        d._poll_new_tasks()

        assert len(d._pending) == 1
        priority, _, enqueued = d._pending[0]
        assert priority == 1
        assert enqueued["task_id"] == "t1"

    def test_skips_cancelled_task(self):
        d = _make_dispatcher()
        task = {"task_id": "t99"}
        msg = _make_message("backtest.tasks.normal", task)
        d._consumer.poll.side_effect = [None, msg, None, None]
        d._cancelled.add("t99")

        d._poll_new_tasks()

        assert len(d._pending) == 0
        d._producer.publish.assert_called_once()  # cancelled result published

    def test_loads_checkpoint_for_resume_task(self):
        d = _make_dispatcher()
        chk = {"bar_index": 50, "account_state": {}, "data_info": {}}
        d._checkpoint.load.return_value = chk

        task = {"task_id": "t2", "resume_from_checkpoint": True}
        msg = _make_message("backtest.tasks.low", task)
        d._consumer.poll.side_effect = [None, None, msg]

        d._poll_new_tasks()

        assert len(d._pending) == 1
        _, _, enqueued = d._pending[0]
        assert enqueued.get("checkpoint") == chk

    def test_invalid_json_is_skipped(self):
        d = _make_dispatcher()
        msg = MagicMock()
        msg.topic = "backtest.tasks.high"
        msg.value = b"not-json"
        d._consumer.poll.side_effect = [msg, None, None, None]

        d._poll_new_tasks()

        assert len(d._pending) == 0

    def test_missing_task_id_is_skipped(self):
        d = _make_dispatcher()
        msg = _make_message("backtest.tasks.high", {"strategy": "sma"})
        d._consumer.poll.side_effect = [msg, None, None, None]

        d._poll_new_tasks()

        assert len(d._pending) == 0


# ---------------------------------------------------------------------------
# _dispatch_pending
# ---------------------------------------------------------------------------


class TestDispatchPending:
    def test_dispatches_task_when_capacity(self):
        d = _make_dispatcher()
        task = {"task_id": "t1", "priority": 1}
        heapq.heappush(d._pending, (1, 0, task))

        d._dispatch_pending()

        d._executor.submit.assert_called_once_with(task)
        assert len(d._pending) == 0

    def test_does_not_dispatch_when_full(self):
        d = _make_dispatcher()
        d._executor.has_capacity.return_value = False

        task = {"task_id": "t3", "priority": 1}
        heapq.heappush(d._pending, (1, 0, task))

        d._dispatch_pending()

        d._executor.submit.assert_not_called()
        assert len(d._pending) == 1

    def test_drops_cancelled_task_from_pending(self):
        d = _make_dispatcher()
        task = {"task_id": "cancelled-task", "priority": 5}
        heapq.heappush(d._pending, (5, 0, task))
        d._cancelled.add("cancelled-task")

        d._dispatch_pending()

        d._executor.submit.assert_not_called()
        assert len(d._pending) == 0
        d._state.set_status.assert_called_with("cancelled-task", "CANCELLED")

    def test_dispatches_multiple_up_to_capacity(self):
        d = _make_dispatcher()
        # has_capacity returns True twice, then False
        d._executor.has_capacity.side_effect = [True, True, False]
        for i in range(4):
            heapq.heappush(d._pending, (5, i, {"task_id": f"t{i}", "priority": 5}))

        d._dispatch_pending()

        assert d._executor.submit.call_count == 2
        assert len(d._pending) == 2


# ---------------------------------------------------------------------------
# _check_preemption
# ---------------------------------------------------------------------------


class TestCheckPreemption:
    def test_no_preemption_when_no_pending(self):
        d = _make_dispatcher()
        d._executor.has_capacity.return_value = False
        d._executor.get_running_tasks.return_value = [
            RunningTaskInfo("t1", 8),
        ]

        d._check_preemption()

        d._executor.cancel.assert_not_called()

    def test_no_preemption_when_capacity_available(self):
        d = _make_dispatcher()
        d._executor.has_capacity.return_value = True
        heapq.heappush(d._pending, (1, 0, {"task_id": "high"}))

        d._check_preemption()

        d._executor.cancel.assert_not_called()

    def test_no_preemption_when_diff_too_small(self):
        d = _make_dispatcher()
        d._executor.has_capacity.return_value = False
        d._executor.get_running_tasks.return_value = [
            RunningTaskInfo("t1", 7),
        ]
        # pending=6, running=7 → diff=1 < MIN_PREEMPT_DIFF=2
        heapq.heappush(d._pending, (6, 0, {"task_id": "p6"}))

        d._check_preemption()

        d._executor.cancel.assert_not_called()

    def test_preempts_lowest_priority_victim(self):
        d = _make_dispatcher()
        d._executor.has_capacity.return_value = False
        d._executor.get_running_tasks.return_value = [
            RunningTaskInfo("low-task", 9),
            RunningTaskInfo("mid-task", 6),
        ]
        # pending=1, victim=9 → diff=8 >= 2
        heapq.heappush(d._pending, (1, 0, {"task_id": "high-task"}))

        d._check_preemption()

        d._executor.cancel.assert_called_once_with("low-task")

    def test_preempts_at_exact_min_diff(self):
        d = _make_dispatcher()
        d._executor.has_capacity.return_value = False
        d._executor.get_running_tasks.return_value = [
            RunningTaskInfo("victim", 5),
        ]
        # pending=3, running=5 → diff=2 == MIN_PREEMPT_DIFF
        heapq.heappush(d._pending, (3, 0, {"task_id": "hi"}))

        d._check_preemption()

        d._executor.cancel.assert_called_once_with("victim")


# ---------------------------------------------------------------------------
# _collect_results
# ---------------------------------------------------------------------------


class TestCollectResults:
    def test_success_deletes_checkpoint(self):
        d = _make_dispatcher()
        d._executor.collect_results.return_value = [
            TaskResult(task_id="t1", priority=5, status="success"),
        ]

        d._collect_results()

        d._checkpoint.delete.assert_called_with("t1")

    def test_failed_deletes_checkpoint(self):
        d = _make_dispatcher()
        d._executor.collect_results.return_value = [
            TaskResult(task_id="t1", priority=5, status="failed", error="oops"),
        ]

        d._collect_results()

        d._checkpoint.delete.assert_called_with("t1")
        d._state.set_status.assert_called()

    def test_preempted_saves_checkpoint_and_requeues(self):
        d = _make_dispatcher()
        chk = {"bar_index": 100, "account_state": {}, "data_info": {}}
        d._executor.collect_results.return_value = [
            TaskResult(task_id="t1", priority=5, status="preempted", checkpoint=chk),
        ]

        d._collect_results()

        d._checkpoint.save.assert_called_once_with(
            task_id="t1",
            bar_index=100,
            account_state={},
            data_info={},
        )
        # Result should be re-queued.
        d._producer.publish.assert_called()
        publish_kwargs = d._producer.publish.call_args
        topic_arg = publish_kwargs[1].get("topic") or publish_kwargs[0][0]
        assert topic_arg in PRIORITY_TOPICS

    def test_publishes_result(self):
        d = _make_dispatcher()
        d._executor.collect_results.return_value = [
            TaskResult(task_id="t1", priority=5, status="success"),
        ]

        d._collect_results()

        # Should publish twice: once for the result, once via _publish_result
        # Actually just once through _publish_result
        d._producer.publish.assert_called_once()
        published = json.loads(d._producer.publish.call_args[1]["payload"])
        assert published["task_id"] == "t1"
        assert published["status"] == "success"

    def test_no_results_is_noop(self):
        d = _make_dispatcher()
        d._executor.collect_results.return_value = []

        d._collect_results()

        d._state.set_status.assert_not_called()


# ---------------------------------------------------------------------------
# _poll_cancels
# ---------------------------------------------------------------------------


class TestPollCancels:
    def test_cancel_signals_executor(self):
        d = _make_dispatcher()
        msg = _make_message(CANCEL_TOPIC, {"task_id": "t1", "cancelled_by": "user"})
        d._consumer.poll.side_effect = [msg, None]

        d._poll_cancels()

        d._executor.cancel.assert_called_once_with("t1")
        assert "t1" in d._cancelled

    def test_cancel_updates_state(self):
        d = _make_dispatcher()
        msg = _make_message(CANCEL_TOPIC, {"task_id": "t2"})
        d._consumer.poll.side_effect = [msg, None]

        d._poll_cancels()

        d._state.set_status.assert_called_with("t2", "CANCELLED", extra={"cancelled_by": "user"})

    def test_malformed_cancel_is_skipped(self):
        d = _make_dispatcher()
        msg = MagicMock()
        msg.topic = CANCEL_TOPIC
        msg.value = b"bad json"
        d._consumer.poll.side_effect = [msg, None]

        d._poll_cancels()  # should not raise


# ---------------------------------------------------------------------------
# _map_status
# ---------------------------------------------------------------------------


class TestMapStatus:
    @pytest.mark.parametrize("raw,expected", [
        ("success", "SUCCESS"),
        ("completed", "SUCCESS"),
        ("failed", "FAILED"),
        ("preempted", "PREEMPTED"),
        ("cancelled", "CANCELLED"),
        ("SUCCESS", "SUCCESS"),
        ("FAILED", "FAILED"),
        ("unknown_status", "FAILED"),
    ])
    def test_map_status(self, raw, expected):
        assert Dispatcher._map_status(raw) == expected


# ---------------------------------------------------------------------------
# shutdown
# ---------------------------------------------------------------------------


class TestShutdown:
    def test_shutdown_calls_executor_shutdown(self):
        d = _make_dispatcher()
        d.shutdown()
        d._executor.shutdown.assert_called_once()

    def test_shutdown_clears_running_flag(self):
        d = _make_dispatcher()
        d.shutdown()
        assert not d._running_flag.is_set()

    def test_shutdown_closes_resources(self):
        d = _make_dispatcher()
        d.shutdown()

        d._consumer.close.assert_called_once()
        d._producer.close.assert_called_once()
        d._state.close.assert_called_once()
        d._checkpoint.close.assert_called_once()
