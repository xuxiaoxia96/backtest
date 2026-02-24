"""Fan-out: multi-symbol parallel split and result merge.

Provides three pure functions that the :class:`RayExecutor` uses to
decide whether to fan-out a task, split it into per-symbol sub-tasks,
and merge the sub-task results back into a single parent result.
"""

import logging
import math
from typing import Optional

logger = logging.getLogger(__name__)


def should_fan_out(task: dict, engine_config: dict) -> bool:
    """Decide whether a task should be split into per-symbol sub-tasks.

    Conditions (all must be true):
    1. The task has more than one stock code.
    2. The strategy class has ``parallelizable = True``.

    Args:
        task: Full task configuration dict.
        engine_config: Engine-level configuration dict.

    Returns:
        True if the task should be fanned out.
    """
    codes = task.get("codes", [])
    if len(codes) <= 1:
        return False

    strategy_name = task.get("strategy", "")
    if not strategy_name:
        return False

    try:
        from backtest_engine.service.engine.strategy_loader import load_strategy
        # Load with empty params just to inspect the class attribute.
        strategy = load_strategy(strategy_name, task.get("strategy_params", {}))
        return getattr(strategy, "parallelizable", False)
    except Exception:
        logger.debug(
            "Cannot determine parallelizable for strategy '%s', skipping fan-out",
            strategy_name,
        )
        return False


def split_task(task: dict) -> list[dict]:
    """Split a multi-code task into per-code sub-tasks.

    Each sub-task receives:
    - A single code in its ``codes`` list.
    - An equal share of the initial cash (``init_cash / N``).
    - A unique ``task_id`` of the form ``{parent_id}__sub_{code}``.

    Args:
        task: The parent task dict.

    Returns:
        List of sub-task dicts, one per code.
    """
    codes = task.get("codes", [])
    n = len(codes)
    if n == 0:
        return []

    parent_id = task.get("task_id", "unknown")
    init_cash = task.get("init_cash", 1_000_000.0)
    sub_cash = init_cash / n

    sub_tasks = []
    for code in codes:
        sub = dict(task)  # shallow copy
        sub["codes"] = [code]
        sub["init_cash"] = sub_cash
        sub["task_id"] = f"{parent_id}__sub_{code}"
        # Remove checkpoint — sub-tasks always start fresh.
        sub.pop("checkpoint", None)
        sub_tasks.append(sub)

    return sub_tasks


def merge_results(sub_results: list[dict], parent_task: dict) -> dict:
    """Merge per-code sub-task results into a single parent result.

    Merging logic:
    - equity_curve: sum equity values by date across sub-tasks.
    - daily_pnl: sum P&L values by date across sub-tasks.
    - trades: concatenate and sort by date.
    - Scalar metrics (sharpe, drawdown, etc.) are recomputed from the
      merged time series.

    Args:
        sub_results: List of raw result dicts from sub-tasks.
        parent_task: The original parent task dict (for metadata).

    Returns:
        A merged result dict with the same structure as a single-task result.
    """
    # Extract the inner "result" dict from each sub-result.
    inner_results = []
    for sr in sub_results:
        r = sr.get("result")
        if r is not None:
            inner_results.append(r)

    if not inner_results:
        return {
            "init_cash": parent_task.get("init_cash", 0),
            "final_equity": 0,
            "total_return": 0,
            "annual_return": 0,
            "sharpe_ratio": 0,
            "max_drawdown": 0,
            "win_rate": 0,
            "profit_factor": 0,
            "trade_count": 0,
            "equity_curve": [],
            "daily_pnl": [],
            "trades": [],
            "codes": parent_task.get("codes", []),
            "start_date": parent_task.get("start_date", ""),
            "end_date": parent_task.get("end_date", ""),
            "strategy": parent_task.get("strategy", ""),
            "strategy_params": parent_task.get("strategy_params", {}),
        }

    # ── Merge equity curves (sum by date) ────────────────────────
    equity_by_date: dict[str, float] = {}
    for r in inner_results:
        for point in r.get("equity_curve", []):
            d = point["date"]
            equity_by_date[d] = equity_by_date.get(d, 0.0) + point["equity"]
    merged_equity = [
        {"date": d, "equity": eq}
        for d, eq in sorted(equity_by_date.items())
    ]

    # ── Merge daily P&L (sum by date) ────────────────────────────
    pnl_by_date: dict[str, float] = {}
    for r in inner_results:
        for point in r.get("daily_pnl", []):
            d = point["date"]
            pnl_by_date[d] = pnl_by_date.get(d, 0.0) + point["pnl"]
    merged_pnl = [
        {"date": d, "pnl": pnl}
        for d, pnl in sorted(pnl_by_date.items())
    ]

    # ── Merge trades (concat + sort by date) ─────────────────────
    merged_trades: list[dict] = []
    for r in inner_results:
        merged_trades.extend(r.get("trades", []))
    merged_trades.sort(key=lambda t: t.get("date", ""))

    # ── Recompute scalar metrics ─────────────────────────────────
    total_init_cash = sum(r.get("init_cash", 0) for r in inner_results)
    total_final_equity = sum(r.get("final_equity", 0) for r in inner_results)

    # Use the metric functions from result_collector.
    from backtest_engine.service.engine.result_collector import (
        _compute_total_return,
        _compute_annual_return,
        _compute_sharpe_ratio,
        _compute_max_drawdown,
        _compute_win_rate,
        _compute_profit_factor,
    )

    total_return = _compute_total_return(total_init_cash, total_final_equity)
    trading_days = len(merged_equity)
    annual_return = _compute_annual_return(total_return, trading_days)
    sharpe = _compute_sharpe_ratio(merged_pnl, total_init_cash)
    max_dd = _compute_max_drawdown(merged_equity)
    win_rate = _compute_win_rate(merged_trades)
    profit_factor = _compute_profit_factor(merged_trades)

    return {
        "init_cash": total_init_cash,
        "final_equity": round(total_final_equity, 2),
        "total_return": round(total_return, 6),
        "annual_return": round(annual_return, 6),
        "sharpe_ratio": round(sharpe, 4),
        "max_drawdown": round(max_dd, 6),
        "win_rate": round(win_rate, 4),
        "profit_factor": (
            round(profit_factor, 4) if not math.isinf(profit_factor) else None
        ),
        "trade_count": len(merged_trades),
        "equity_curve": merged_equity,
        "daily_pnl": merged_pnl,
        "trades": merged_trades,
        "codes": parent_task.get("codes", []),
        "start_date": parent_task.get("start_date", ""),
        "end_date": parent_task.get("end_date", ""),
        "strategy": parent_task.get("strategy", ""),
        "strategy_params": parent_task.get("strategy_params", {}),
        "commission_rate": inner_results[0].get("commission_rate", 0),
        "slippage": inner_results[0].get("slippage", 0),
    }
