"""Unit tests for Account — buy/sell/settle core logic."""

import pytest

from backtest_engine.service.engine.account import Account, Position


class TestAccountBuy:
    def test_buy_deducts_cash(self, account):
        account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        assert account.cash == 1_000_000.0 - 100.0 * 10

    def test_buy_creates_position(self, account):
        account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        assert "600519" in account.positions
        assert account.positions["600519"].volume == 10

    def test_buy_sets_cost(self, account):
        account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        assert account.positions["600519"].cost == 100.0

    def test_buy_weighted_average_cost(self, account):
        account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        account.buy("600519", price=200.0, volume=10, date="2024-01-02")
        # weighted avg: (100*10 + 200*10) / 20 = 150
        assert account.positions["600519"].cost == pytest.approx(150.0)
        assert account.positions["600519"].volume == 20

    def test_buy_returns_trade_dict(self, account):
        trade = account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        assert trade is not None
        assert trade["direction"] == "BUY"
        assert trade["code"] == "600519"
        assert trade["volume"] == 10

    def test_buy_insufficient_cash_returns_none(self):
        acct = Account(init_cash=500.0)
        trade = acct.buy("600519", price=100.0, volume=10, date="2024-01-01")
        assert trade is None
        assert acct.cash == 500.0  # cash unchanged

    def test_buy_zero_volume_returns_none(self, account):
        trade = account.buy("600519", price=100.0, volume=0, date="2024-01-01")
        assert trade is None

    def test_buy_negative_volume_returns_none(self, account):
        trade = account.buy("600519", price=100.0, volume=-5, date="2024-01-01")
        assert trade is None

    def test_buy_with_slippage(self):
        acct = Account(init_cash=1_000_000.0, slippage=0.01)
        trade = acct.buy("600519", price=100.0, volume=10, date="2024-01-01")
        assert trade is not None
        assert trade["price"] == pytest.approx(101.0)  # 100 * 1.01

    def test_buy_with_commission(self, account_with_fees):
        trade = account_with_fees.buy("600519", price=1000.0, volume=10, date="2024-01-01")
        assert trade is not None
        assert trade["commission"] == pytest.approx(1000.0 * 10 * 0.0003 * (1 + 0.001), rel=1e-3)

    def test_buy_appends_to_trades(self, account):
        account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        account.buy("000858", price=50.0, volume=20, date="2024-01-02")
        assert len(account.trades) == 2


class TestAccountSell:
    def test_sell_credits_cash(self, account):
        account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        cash_before = account.cash
        account.sell("600519", price=120.0, volume=10, date="2024-01-02")
        assert account.cash == pytest.approx(cash_before + 120.0 * 10)

    def test_sell_reduces_position(self, account):
        account.buy("600519", price=100.0, volume=20, date="2024-01-01")
        account.sell("600519", price=110.0, volume=5, date="2024-01-02")
        assert account.positions["600519"].volume == 15

    def test_sell_removes_position_on_full_exit(self, account):
        account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        account.sell("600519", price=110.0, volume=10, date="2024-01-02")
        assert "600519" not in account.positions

    def test_sell_without_position_returns_none(self, account):
        trade = account.sell("600519", price=100.0, volume=10, date="2024-01-01")
        assert trade is None

    def test_sell_more_than_held_returns_none(self, account):
        account.buy("600519", price=100.0, volume=5, date="2024-01-01")
        trade = account.sell("600519", price=100.0, volume=10, date="2024-01-02")
        assert trade is None
        assert account.positions["600519"].volume == 5  # unchanged

    def test_sell_zero_volume_returns_none(self, account):
        account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        trade = account.sell("600519", price=100.0, volume=0, date="2024-01-02")
        assert trade is None

    def test_sell_with_slippage(self):
        acct = Account(init_cash=1_000_000.0, slippage=0.01)
        acct.buy("600519", price=100.0, volume=10, date="2024-01-01")
        trade = acct.sell("600519", price=200.0, volume=10, date="2024-01-02")
        assert trade is not None
        assert trade["price"] == pytest.approx(198.0)  # 200 * (1 - 0.01)

    def test_sell_returns_trade_dict(self, account):
        account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        trade = account.sell("600519", price=120.0, volume=10, date="2024-01-02")
        assert trade is not None
        assert trade["direction"] == "SELL"
        assert trade["code"] == "600519"


class TestAccountSettle:
    def test_settle_records_equity(self, account):
        account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        account.settle("2024-01-01", close_prices={"600519": 110.0})
        assert len(account.equity_curve) == 1
        # cash after buy: 1_000_000 - 1000 = 999_000; position value = 110*10=1100
        assert account.equity_curve[0]["equity"] == pytest.approx(999_000.0 + 1100.0)

    def test_settle_records_pnl(self, account):
        account.settle("2024-01-01", close_prices={})
        assert len(account.daily_pnl) == 1
        assert account.daily_pnl[0]["pnl"] == pytest.approx(0.0)

    def test_settle_accumulates_equity_curve(self, account):
        account.settle("2024-01-01", close_prices={})
        account.settle("2024-01-02", close_prices={})
        assert len(account.equity_curve) == 2

    def test_settle_falls_back_to_cost_without_close_price(self, account):
        account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        account.settle("2024-01-01", close_prices={})  # no price provided
        # position valued at cost = 100*10=1000; cash = 999_000
        assert account.equity_curve[0]["equity"] == pytest.approx(1_000_000.0)

    def test_settle_updates_total_equity(self, account):
        account.settle("2024-01-01", close_prices={})
        assert account.total_equity == pytest.approx(1_000_000.0)


class TestAccountSnapshot:
    def test_snapshot_and_restore_round_trip(self, account):
        account.buy("600519", price=100.0, volume=10, date="2024-01-01")
        snap = account.snapshot()

        new_account = Account(init_cash=1_000_000.0)
        new_account.restore(snap)

        assert new_account.cash == pytest.approx(account.cash)
        assert "600519" in new_account.positions
        assert new_account.positions["600519"].volume == 10
        assert new_account.total_equity == pytest.approx(account.total_equity)
