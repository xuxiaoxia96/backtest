"""Unit tests for fan-out: should_fan_out, split_task, merge_results."""

import math
from unittest.mock import MagicMock, patch

import pytest

# ---------------------------------------------------------------------------
# Module-level stubs
# ---------------------------------------------------------------------------

import sys
import types

# Ensure ray is mocked for any transitive imports.
if "ray" not in sys.modules:
    _fake_ray = types.ModuleType("ray")
    _fake_ray.remote = lambda *a, **kw: (lambda cls: cls)
    sys.modules["ray"] = _fake_ray

from backtest_engine.service.scheduler.executor.fan_out import (  # noqa: E402
    should_fan_out,
    split_task,
    merge_results,
)


# ---------------------------------------------------------------------------
# should_fan_out
# ---------------------------------------------------------------------------


class TestShouldFanOut:
    def test_single_code_returns_false(self):
        task = {"codes": ["600519"], "strategy": "dual_ma"}
        assert should_fan_out(task, {}) is False

    def test_empty_codes_returns_false(self):
        task = {"codes": [], "strategy": "dual_ma"}
        assert should_fan_out(task, {}) is False

    def test_no_strategy_returns_false(self):
        task = {"codes": ["A", "B"]}
        assert should_fan_out(task, {}) is False

    def test_parallelizable_strategy_returns_true(self):
        mock_strategy = MagicMock()
        mock_strategy.parallelizable = True

        with patch(
            "backtest_engine.service.engine.strategy_loader.load_strategy",
            return_value=mock_strategy,
        ):
            task = {"codes": ["A", "B"], "strategy": "dual_ma", "strategy_params": {}}
            assert should_fan_out(task, {}) is True

    def test_non_parallelizable_strategy_returns_false(self):
        mock_strategy = MagicMock()
        mock_strategy.parallelizable = False

        with patch(
            "backtest_engine.service.engine.strategy_loader.load_strategy",
            return_value=mock_strategy,
        ):
            task = {"codes": ["A", "B"], "strategy": "pair_trade", "strategy_params": {}}
            assert should_fan_out(task, {}) is False

    def test_strategy_load_failure_returns_false(self):
        with patch(
            "backtest_engine.service.engine.strategy_loader.load_strategy",
            side_effect=ImportError("no module"),
        ):
            task = {"codes": ["A", "B"], "strategy": "broken", "strategy_params": {}}
            assert should_fan_out(task, {}) is False


# ---------------------------------------------------------------------------
# split_task
# ---------------------------------------------------------------------------


class TestSplitTask:
    def test_splits_into_per_code_tasks(self):
        task = {
            "task_id": "p1",
            "priority": 3,
            "codes": ["A", "B", "C"],
            "init_cash": 900_000.0,
            "start_date": "2020-01-01",
            "end_date": "2020-12-31",
            "strategy": "dual_ma",
            "strategy_params": {"fast": 5},
        }

        subs = split_task(task)

        assert len(subs) == 3
        assert subs[0]["task_id"] == "p1__sub_A"
        assert subs[1]["task_id"] == "p1__sub_B"
        assert subs[2]["task_id"] == "p1__sub_C"

        # Each gets 1/3 of cash.
        for s in subs:
            assert s["init_cash"] == 300_000.0
            assert len(s["codes"]) == 1
            assert s["strategy"] == "dual_ma"
            assert s["strategy_params"] == {"fast": 5}

    def test_single_code_produces_one_sub_task(self):
        task = {"task_id": "p1", "codes": ["X"], "init_cash": 100_000.0}
        subs = split_task(task)
        assert len(subs) == 1
        assert subs[0]["task_id"] == "p1__sub_X"
        assert subs[0]["init_cash"] == 100_000.0

    def test_empty_codes_produces_no_sub_tasks(self):
        task = {"task_id": "p1", "codes": []}
        subs = split_task(task)
        assert len(subs) == 0

    def test_checkpoint_removed_from_sub_tasks(self):
        task = {
            "task_id": "p1",
            "codes": ["A", "B"],
            "init_cash": 200_000.0,
            "checkpoint": {"bar_index": 42},
        }
        subs = split_task(task)
        for s in subs:
            assert "checkpoint" not in s

    def test_default_init_cash(self):
        task = {"task_id": "p1", "codes": ["A", "B"]}
        subs = split_task(task)
        for s in subs:
            assert s["init_cash"] == 500_000.0  # 1_000_000 / 2


# ---------------------------------------------------------------------------
# merge_results
# ---------------------------------------------------------------------------


class TestMergeResults:
    def test_merge_equity_curves(self):
        sub1 = {
            "status": "SUCCESS",
            "result": {
                "init_cash": 500_000,
                "final_equity": 550_000,
                "equity_curve": [
                    {"date": "2020-01-01", "equity": 500_000},
                    {"date": "2020-01-02", "equity": 550_000},
                ],
                "daily_pnl": [
                    {"date": "2020-01-01", "pnl": 0},
                    {"date": "2020-01-02", "pnl": 50_000},
                ],
                "trades": [],
                "commission_rate": 0.0003,
                "slippage": 0.0,
            },
        }
        sub2 = {
            "status": "SUCCESS",
            "result": {
                "init_cash": 500_000,
                "final_equity": 480_000,
                "equity_curve": [
                    {"date": "2020-01-01", "equity": 500_000},
                    {"date": "2020-01-02", "equity": 480_000},
                ],
                "daily_pnl": [
                    {"date": "2020-01-01", "pnl": 0},
                    {"date": "2020-01-02", "pnl": -20_000},
                ],
                "trades": [],
                "commission_rate": 0.0003,
                "slippage": 0.0,
            },
        }

        parent = {
            "task_id": "p1",
            "codes": ["A", "B"],
            "start_date": "2020-01-01",
            "end_date": "2020-01-02",
            "strategy": "dual_ma",
            "strategy_params": {},
        }

        merged = merge_results([sub1, sub2], parent)

        # Equity should be summed.
        assert len(merged["equity_curve"]) == 2
        assert merged["equity_curve"][0]["equity"] == 1_000_000  # 500k + 500k
        assert merged["equity_curve"][1]["equity"] == 1_030_000  # 550k + 480k

        # PnL should be summed.
        assert merged["daily_pnl"][1]["pnl"] == 30_000  # 50k + (-20k)

        # Cash totals.
        assert merged["init_cash"] == 1_000_000
        assert merged["final_equity"] == 1_030_000.0

    def test_merge_trades_sorted_by_date(self):
        sub1 = {
            "status": "SUCCESS",
            "result": {
                "init_cash": 500_000,
                "final_equity": 500_000,
                "equity_curve": [],
                "daily_pnl": [],
                "trades": [
                    {"date": "2020-01-03", "code": "A", "direction": "BUY", "price": 100, "volume": 10},
                ],
                "commission_rate": 0.0003,
                "slippage": 0.0,
            },
        }
        sub2 = {
            "status": "SUCCESS",
            "result": {
                "init_cash": 500_000,
                "final_equity": 500_000,
                "equity_curve": [],
                "daily_pnl": [],
                "trades": [
                    {"date": "2020-01-01", "code": "B", "direction": "BUY", "price": 50, "volume": 20},
                ],
                "commission_rate": 0.0003,
                "slippage": 0.0,
            },
        }

        merged = merge_results([sub1, sub2], {"task_id": "p1", "codes": ["A", "B"]})

        assert len(merged["trades"]) == 2
        assert merged["trades"][0]["date"] == "2020-01-01"
        assert merged["trades"][1]["date"] == "2020-01-03"

    def test_merge_empty_sub_results(self):
        merged = merge_results([], {"task_id": "p1", "codes": [], "init_cash": 0})

        assert merged["trade_count"] == 0
        assert merged["equity_curve"] == []
        assert merged["daily_pnl"] == []

    def test_merge_recomputes_metrics(self):
        sub1 = {
            "status": "SUCCESS",
            "result": {
                "init_cash": 500_000,
                "final_equity": 600_000,
                "equity_curve": [
                    {"date": "2020-01-01", "equity": 500_000},
                    {"date": "2020-01-02", "equity": 600_000},
                ],
                "daily_pnl": [
                    {"date": "2020-01-01", "pnl": 0},
                    {"date": "2020-01-02", "pnl": 100_000},
                ],
                "trades": [],
                "commission_rate": 0.0003,
                "slippage": 0.0,
            },
        }

        merged = merge_results([sub1], {"task_id": "p1", "codes": ["A"]})

        # total_return = (600k - 500k) / 500k = 0.2
        assert merged["total_return"] == 0.2
        assert merged["max_drawdown"] == 0.0  # no drawdown in a monotonically rising curve

    def test_merge_no_inner_result(self):
        """Sub-results without 'result' key are skipped."""
        sub1 = {"status": "SUCCESS"}  # missing 'result'

        merged = merge_results([sub1], {"task_id": "p1", "codes": ["A"], "init_cash": 100})

        assert merged["trade_count"] == 0
        assert merged["equity_curve"] == []


# ---------------------------------------------------------------------------
# Error handling
# ---------------------------------------------------------------------------


class TestFanOutErrors:
    def test_partial_failure_still_processes(self):
        """When some sub-results have 'result' and others don't, merge what we can."""
        sub_ok = {
            "status": "SUCCESS",
            "result": {
                "init_cash": 500_000,
                "final_equity": 550_000,
                "equity_curve": [{"date": "2020-01-01", "equity": 550_000}],
                "daily_pnl": [{"date": "2020-01-01", "pnl": 50_000}],
                "trades": [],
                "commission_rate": 0.0003,
                "slippage": 0.0,
            },
        }
        sub_empty = {"status": "SUCCESS"}  # no result dict

        merged = merge_results([sub_ok, sub_empty], {"task_id": "p1", "codes": ["A", "B"]})

        assert merged["init_cash"] == 500_000
        assert merged["final_equity"] == 550_000.0
