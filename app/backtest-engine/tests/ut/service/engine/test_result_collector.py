"""Unit tests for result_collector — Sharpe ratio and max drawdown."""

import math
import pytest

from backtest_engine.service.engine.account import Account
from backtest_engine.service.engine.result_collector import (
    _compute_max_drawdown,
    _compute_sharpe_ratio,
    _compute_total_return,
    _compute_annual_return,
    collect_result,
)


class TestComputeTotalReturn:
    def test_positive_return(self):
        assert _compute_total_return(1_000_000.0, 1_100_000.0) == pytest.approx(0.1)

    def test_negative_return(self):
        assert _compute_total_return(1_000_000.0, 900_000.0) == pytest.approx(-0.1)

    def test_zero_return(self):
        assert _compute_total_return(1_000_000.0, 1_000_000.0) == pytest.approx(0.0)

    def test_zero_init_cash(self):
        assert _compute_total_return(0.0, 100_000.0) == 0.0


class TestComputeAnnualReturn:
    def test_zero_trading_days(self):
        assert _compute_annual_return(0.1, 0) == 0.0

    def test_annualises_correctly(self):
        # 10% return over 252 days = 10% annual return
        result = _compute_annual_return(0.1, 252)
        assert result == pytest.approx(0.1, rel=1e-6)

    def test_negative_total_return_base_zero(self):
        # base = 1 + (-1.0) = 0 → clamp to -1
        assert _compute_annual_return(-1.0, 252) == -1.0


class TestComputeSharpeRatio:
    def test_empty_pnl_returns_zero(self):
        assert _compute_sharpe_ratio([], 1_000_000.0) == 0.0

    def test_single_day_returns_zero(self):
        pnl = [{"date": "2024-01-01", "pnl": 1000.0}]
        assert _compute_sharpe_ratio(pnl, 1_000_000.0) == 0.0

    def test_constant_returns_zero_sharpe(self):
        # Constant positive P&L → std = 0 → sharpe = 0
        pnl = [{"date": f"2024-01-{i:02d}", "pnl": 0.0} for i in range(1, 11)]
        result = _compute_sharpe_ratio(pnl, 1_000_000.0)
        assert result == 0.0

    def test_positive_sharpe(self):
        # Consistently positive daily P&L → positive Sharpe
        pnl = [{"date": f"2024-{i:02d}-01", "pnl": 1000.0} for i in range(1, 13)]
        result = _compute_sharpe_ratio(pnl, 1_000_000.0)
        assert result > 0.0

    def test_negative_sharpe(self):
        # Consistently negative daily P&L → negative Sharpe
        pnl = [{"date": f"2024-{i:02d}-01", "pnl": -1000.0} for i in range(1, 13)]
        result = _compute_sharpe_ratio(pnl, 1_000_000.0)
        assert result < 0.0


class TestComputeMaxDrawdown:
    def test_no_drawdown(self):
        curve = [
            {"date": "2024-01-01", "equity": 1_000_000.0},
            {"date": "2024-01-02", "equity": 1_010_000.0},
            {"date": "2024-01-03", "equity": 1_020_000.0},
        ]
        assert _compute_max_drawdown(curve) == pytest.approx(0.0)

    def test_simple_drawdown(self):
        curve = [
            {"date": "2024-01-01", "equity": 1_000_000.0},
            {"date": "2024-01-02", "equity": 1_100_000.0},
            {"date": "2024-01-03", "equity": 880_000.0},  # dd = (1.1M-0.88M)/1.1M = 20%
        ]
        result = _compute_max_drawdown(curve)
        assert result == pytest.approx(0.2, rel=1e-4)

    def test_empty_curve_returns_zero(self):
        assert _compute_max_drawdown([]) == 0.0

    def test_single_point_returns_zero(self):
        curve = [{"date": "2024-01-01", "equity": 1_000_000.0}]
        assert _compute_max_drawdown(curve) == 0.0

    def test_recovery_does_not_reduce_max_dd(self):
        curve = [
            {"date": "2024-01-01", "equity": 1_000_000.0},
            {"date": "2024-01-02", "equity": 800_000.0},   # dd = 20%
            {"date": "2024-01-03", "equity": 900_000.0},   # still below peak
            {"date": "2024-01-04", "equity": 1_100_000.0}, # new peak
        ]
        result = _compute_max_drawdown(curve)
        assert result == pytest.approx(0.2, rel=1e-4)


class TestCollectResult:
    def _make_account_with_history(self):
        acct = Account(init_cash=1_000_000.0)
        acct.buy("600519", price=100.0, volume=100, date="2024-01-01")
        acct.settle("2024-01-01", {"600519": 105.0})
        acct.sell("600519", price=105.0, volume=100, date="2024-01-02")
        acct.settle("2024-01-02", {})
        return acct

    def test_result_has_required_keys(self):
        acct = self._make_account_with_history()
        config = {"codes": ["600519"], "start_date": "2024-01-01", "end_date": "2024-01-31",
                  "strategy": "test", "strategy_params": {}}
        result = collect_result(acct, config)
        for key in ("init_cash", "final_equity", "total_return", "annual_return",
                    "sharpe_ratio", "max_drawdown", "win_rate", "trade_count",
                    "equity_curve", "daily_pnl", "trades"):
            assert key in result, f"Missing key: {key}"

    def test_init_cash_matches(self):
        acct = Account(init_cash=500_000.0)
        result = collect_result(acct, {})
        assert result["init_cash"] == 500_000.0

    def test_trade_count_matches(self):
        acct = self._make_account_with_history()
        result = collect_result(acct, {})
        assert result["trade_count"] == len(acct.trades)
