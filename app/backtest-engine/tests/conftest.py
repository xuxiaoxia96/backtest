"""Shared pytest fixtures for backtest-engine tests."""

import pytest

from backtest_engine.service.engine.account import Account


@pytest.fixture
def account():
    """Return a fresh Account with 1,000,000 initial cash."""
    return Account(init_cash=1_000_000.0, commission_rate=0.0, slippage=0.0)


@pytest.fixture
def account_with_fees():
    """Return a fresh Account with realistic commission and slippage."""
    return Account(init_cash=1_000_000.0, commission_rate=0.0003, slippage=0.001)
