"""Result collection and performance metric computation.

Computes standard backtest performance metrics from the Account state
and returns a comprehensive result dict suitable for API responses and
persistence.
"""

import logging
import math
from typing import Optional

import numpy as np

from backtest_engine.service.engine.account import Account

logger = logging.getLogger(__name__)

# Risk-free rate for Sharpe ratio calculation (annualised).
DEFAULT_RISK_FREE_RATE: float = 0.02

# Trading days per year for annualisation.
TRADING_DAYS_PER_YEAR: int = 252


def _compute_total_return(init_cash: float, final_equity: float) -> float:
    """Compute total return as a fraction.

    Args:
        init_cash: Starting cash.
        final_equity: Final equity value.

    Returns:
        Total return (e.g. 0.15 for 15%).
    """
    if init_cash <= 0:
        return 0.0
    return (final_equity - init_cash) / init_cash


def _compute_annual_return(total_return: float, trading_days: int) -> float:
    """Annualise the total return.

    Uses the formula:
        annual_return = (1 + total_return)^(252 / trading_days) - 1

    Args:
        total_return: Cumulative return (e.g. 0.15 for 15%).
        trading_days: Number of trading days in the backtest.

    Returns:
        Annualised return.
    """
    if trading_days <= 0:
        return 0.0
    base = 1.0 + total_return
    if base <= 0:
        return -1.0
    exponent = TRADING_DAYS_PER_YEAR / trading_days
    return math.pow(base, exponent) - 1.0


def _compute_sharpe_ratio(
    daily_pnl: list[dict],
    init_cash: float,
    risk_free_rate: float = DEFAULT_RISK_FREE_RATE,
) -> float:
    """Compute the annualised Sharpe ratio from daily P&L.

    Sharpe = (mean_daily_return - daily_risk_free) / std_daily_return * sqrt(252)

    Args:
        daily_pnl: List of {"date": ..., "pnl": ...} dicts.
        init_cash: Initial cash for computing returns.
        risk_free_rate: Annual risk-free rate (default 0.02).

    Returns:
        Annualised Sharpe ratio.  Returns 0.0 if there are fewer
        than 2 data points or if standard deviation is zero.
    """
    if len(daily_pnl) < 2 or init_cash <= 0:
        return 0.0

    # Convert P&L to daily returns.
    # Use the running equity to compute returns properly.
    pnl_values = np.array([d["pnl"] for d in daily_pnl], dtype=np.float64)

    # Build the equity series to compute percentage returns.
    equity = np.empty(len(pnl_values) + 1, dtype=np.float64)
    equity[0] = init_cash
    for i, pnl in enumerate(pnl_values):
        equity[i + 1] = equity[i] + pnl

    # Daily percentage returns (skip the first entry which is the initial cash).
    daily_returns = np.diff(equity) / equity[:-1]

    mean_return = np.mean(daily_returns)
    std_return = np.std(daily_returns, ddof=1)

    if std_return == 0 or np.isnan(std_return):
        return 0.0

    daily_rf = risk_free_rate / TRADING_DAYS_PER_YEAR
    sharpe = (mean_return - daily_rf) / std_return * math.sqrt(TRADING_DAYS_PER_YEAR)

    return float(sharpe)


def _compute_max_drawdown(equity_curve: list[dict]) -> float:
    """Compute the maximum drawdown from the equity curve.

    Max drawdown = max(peak - trough) / peak, measured from the
    peak to the subsequent trough.

    Args:
        equity_curve: List of {"date": ..., "equity": ...} dicts.

    Returns:
        Maximum drawdown as a positive fraction (e.g. 0.10 for 10%).
        Returns 0.0 if the equity curve has fewer than 2 points.
    """
    if len(equity_curve) < 2:
        return 0.0

    equities = np.array([d["equity"] for d in equity_curve], dtype=np.float64)

    peak = equities[0]
    max_dd = 0.0

    for eq in equities:
        if eq > peak:
            peak = eq
        if peak > 0:
            dd = (peak - eq) / peak
            if dd > max_dd:
                max_dd = dd

    return float(max_dd)


def _compute_win_rate(trades: list[dict]) -> float:
    """Compute the win rate from paired buy/sell trades.

    A "win" is defined as a sell where the sell price exceeds the
    corresponding buy's average entry price.  For simplicity, this
    implementation counts individual SELL trades where the sell price
    exceeds the cost.  If trades are unpaired, counts SELL trades with
    positive implied profit.

    Args:
        trades: List of trade dicts from the Account.

    Returns:
        Win rate as a fraction (0.0 to 1.0).  Returns 0.0 if there
        are no sell trades.
    """
    # Track average buy prices per code.
    buy_avg: dict[str, list[float]] = {}
    wins = 0
    total_sells = 0

    for trade in trades:
        code = trade["code"]
        if trade["direction"] == "BUY":
            if code not in buy_avg:
                buy_avg[code] = []
            buy_avg[code].append(trade["price"])
        elif trade["direction"] == "SELL":
            total_sells += 1
            avg_buy_price = 0.0
            if code in buy_avg and buy_avg[code]:
                avg_buy_price = sum(buy_avg[code]) / len(buy_avg[code])
            if trade["price"] > avg_buy_price and avg_buy_price > 0:
                wins += 1

    if total_sells == 0:
        return 0.0

    return wins / total_sells


def _compute_profit_factor(trades: list[dict]) -> float:
    """Compute the profit factor (gross profit / gross loss).

    Args:
        trades: List of trade dicts from the Account.

    Returns:
        Profit factor.  Returns 0.0 if there is no gross loss.
    """
    gross_profit = 0.0
    gross_loss = 0.0

    buy_costs: dict[str, float] = {}

    for trade in trades:
        code = trade["code"]
        if trade["direction"] == "BUY":
            buy_costs[code] = trade["price"]
        elif trade["direction"] == "SELL":
            buy_price = buy_costs.get(code, 0.0)
            pnl = (trade["price"] - buy_price) * trade["volume"]
            if pnl > 0:
                gross_profit += pnl
            else:
                gross_loss += abs(pnl)

    if gross_loss == 0:
        return float("inf") if gross_profit > 0 else 0.0

    return gross_profit / gross_loss


def collect_result(account: Account, config: dict) -> dict:
    """Collect and compute all backtest results from the Account.

    Computes performance metrics including total return, annual return,
    Sharpe ratio, max drawdown, win rate, and profit factor.  Packages
    them alongside the raw equity curve, daily P&L, and trade list into
    a single result dict.

    Args:
        account: The Account instance after the backtest completes.
        config: The backtest configuration dict (used for metadata).

    Returns:
        A comprehensive result dict containing:
            - init_cash, final_equity
            - total_return, annual_return
            - sharpe_ratio, max_drawdown
            - win_rate, profit_factor
            - trade_count
            - equity_curve, daily_pnl, trades
            - config metadata (codes, date range, strategy)
    """
    init_cash = account.init_cash
    final_equity = account.total_equity

    # Determine the number of trading days.
    trading_days = len(account.equity_curve)

    total_return = _compute_total_return(init_cash, final_equity)
    annual_return = _compute_annual_return(total_return, trading_days)
    sharpe = _compute_sharpe_ratio(account.daily_pnl, init_cash)
    max_dd = _compute_max_drawdown(account.equity_curve)
    win_rate = _compute_win_rate(account.trades)
    profit_factor = _compute_profit_factor(account.trades)

    result = {
        # ── Account summary ──────────────────────────────────────
        "init_cash": init_cash,
        "final_equity": round(final_equity, 2),

        # ── Performance metrics ──────────────────────────────────
        "total_return": round(total_return, 6),
        "annual_return": round(annual_return, 6),
        "sharpe_ratio": round(sharpe, 4),
        "max_drawdown": round(max_dd, 6),
        "win_rate": round(win_rate, 4),
        "profit_factor": round(profit_factor, 4) if not math.isinf(profit_factor) else None,
        "trade_count": len(account.trades),

        # ── Time series ──────────────────────────────────────────
        "equity_curve": account.equity_curve,
        "daily_pnl": account.daily_pnl,
        "trades": account.trades,

        # ── Config metadata ──────────────────────────────────────
        "codes": config.get("codes", []),
        "start_date": config.get("start_date", ""),
        "end_date": config.get("end_date", ""),
        "strategy": config.get("strategy", ""),
        "strategy_params": config.get("strategy_params", {}),
        "commission_rate": account.commission_rate,
        "slippage": account.slippage,
    }

    logger.info(
        "Result collected: return=%.2f%%, sharpe=%.2f, max_dd=%.2f%%, trades=%d",
        total_return * 100, sharpe, max_dd * 100, len(account.trades),
    )

    return result
