"""Core backtest execution engine.

The :class:`BacktestRunner` orchestrates the full backtest lifecycle:
data loading, account initialisation, strategy instantiation, the
main bar-by-bar loop with preemption support, daily settlement, and
result collection.
"""

import logging
import time
from multiprocessing.synchronize import Event as EventType
from typing import Callable, Optional

from backtest_engine.service.engine.account import Account
from backtest_engine.service.engine.data_loader import load_parquet
from backtest_engine.service.engine.result_collector import collect_result
from backtest_engine.service.engine.strategy_loader import load_strategy

logger = logging.getLogger(__name__)


class BacktestRunner:
    """Execute a single backtest run with preemption and checkpoint support.

    Args:
        config: Backtest configuration dict containing:
            - codes: list[str] -- stock codes
            - start_date: str -- YYYY-MM-DD
            - end_date: str -- YYYY-MM-DD
            - strategy: str -- strategy name
            - strategy_params: dict -- strategy parameters
            - init_cash: float -- starting cash (optional)
            - commission_rate: float -- commission rate (optional)
            - slippage: float -- slippage fraction (optional)
        engine_config: Engine-level configuration (from engine.yaml).
        checkpoint: Previous checkpoint dict for resuming a preempted run.
    """

    def __init__(
        self,
        config: dict,
        engine_config: Optional[dict] = None,
        checkpoint: Optional[dict] = None,
        preloaded_data: Optional["pd.DataFrame"] = None,
    ) -> None:
        self.config = config
        self.engine_config = engine_config or {}
        self.checkpoint = checkpoint
        self._preloaded_data = preloaded_data

    def run(
        self,
        preempt_event: Optional[EventType] = None,
        progress_callback: Optional[Callable[[int, int], None]] = None,
        should_stop: Optional[Callable[[], bool]] = None,
    ) -> dict:
        """Execute the main backtest loop.

        Iterates through each bar in the loaded data, executing the
        strategy's ``on_bar`` method, processing generated orders, and
        performing daily settlement.  Supports preemption at configurable
        intervals and progress reporting.

        Args:
            preempt_event: A multiprocessing.Event that is set when
                           the scheduler requests the worker to yield
                           (local multiprocessing mode).
            progress_callback: Optional callable(current_bar, total_bars)
                               invoked periodically for progress reporting.
            should_stop: Optional callable that returns True when the runner
                         should yield (Ray mode).  Checked at the same
                         checkpoint interval as preempt_event.

        Returns:
            A dict with one of:
                - {"status": "SUCCESS", "result": {...}}
                - {"status": "PREEMPTED", "checkpoint": {...}}
                - {"status": "FAILED", "error": str}
        """
        try:
            return self._run_impl(preempt_event, progress_callback, should_stop)
        except Exception as exc:
            logger.exception("Backtest failed: %s", exc)
            return {
                "status": "FAILED",
                "error": str(exc),
            }

    def _run_impl(
        self,
        preempt_event: Optional[EventType],
        progress_callback: Optional[Callable[[int, int], None]],
        should_stop: Optional[Callable[[], bool]] = None,
    ) -> dict:
        """Internal implementation of the backtest loop."""
        t0 = time.monotonic()

        # ── 1. Extract configuration ────────────────────────────────

        codes: list[str] = self.config.get("codes", [])
        start_date: str = self.config["start_date"]
        end_date: str = self.config["end_date"]
        strategy_name: str = self.config["strategy"]
        strategy_params: dict = self.config.get("strategy_params", {})

        # Account parameters with defaults from engine_config.
        account_cfg = self.engine_config.get("account", {})
        init_cash: float = self.config.get(
            "init_cash",
            account_cfg.get("default_init_cash", 1_000_000.0),
        )
        commission_rate: float = self.config.get(
            "commission_rate",
            account_cfg.get("commission_rate", 0.0003),
        )
        slippage: float = self.config.get(
            "slippage",
            account_cfg.get("slippage", 0.0),
        )

        # Data directory.
        data_dir: str = self.engine_config.get("data", {}).get(
            "parquet_dir", "../../data/parquet"
        )

        # Checkpoint interval.
        checkpoint_cfg = self.engine_config.get("checkpoint", {})
        checkpoint_interval: int = checkpoint_cfg.get("interval_bars", 200)

        logger.info(
            "Starting backtest: codes=%s, range=%s~%s, strategy=%s, cash=%.0f",
            codes, start_date, end_date, strategy_name, init_cash,
        )

        # ── 2. Load data ────────────────────────────────────────────

        if self._preloaded_data is not None:
            data = self._preloaded_data
            logger.info("Using pre-loaded data (%d rows)", len(data))
        else:
            data = load_parquet(codes, start_date, end_date, data_dir)
        total_bars = len(data)

        if total_bars == 0:
            logger.warning("No data loaded, returning empty result")
            account = Account(init_cash, commission_rate, slippage)
            return {
                "status": "SUCCESS",
                "result": collect_result(account, self.config),
            }

        logger.info("Loaded %d bars", total_bars)

        # ── 3. Initialise account ───────────────────────────────────

        account = Account(init_cash, commission_rate, slippage)

        if self.checkpoint:
            account_state = self.checkpoint.get("account_state")
            if account_state:
                account.restore(account_state)
                logger.info("Restored account from checkpoint")

        # ── 4. Load and initialise strategy ─────────────────────────

        strategy = load_strategy(strategy_name, strategy_params)
        strategy.on_init(account)

        # ── Pre-extract numpy arrays for O(1) bar access ─────────
        # Avoids pandas iloc overhead (~100x faster per access).
        _col_names = data.columns.tolist()
        _arrays = {col: data[col].values for col in _col_names}
        _dates = _arrays["date"]

        # Pre-build date-group index: date -> (start_idx, end_idx).
        # Data is sorted by (date, code), so dates are contiguous.
        _date_groups: dict[str, tuple[int, int]] = {}
        _prev_d = None
        _group_start = 0
        for _i in range(total_bars):
            _d = str(_dates[_i])
            if _d != _prev_d:
                if _prev_d is not None:
                    _date_groups[_prev_d] = (_group_start, _i)
                _prev_d = _d
                _group_start = _i
        if _prev_d is not None:
            _date_groups[_prev_d] = (_group_start, total_bars)

        def _fast_close_prices(date: str) -> dict[str, float]:
            """O(codes-per-day) close-price lookup via pre-built date index."""
            if date not in _date_groups:
                return {}
            start, end = _date_groups[date]
            prices: dict[str, float] = {}
            code_arr = _arrays.get("code")
            close_arr = _arrays["close"]
            if code_arr is not None:
                for j in range(start, end):
                    prices[str(code_arr[j])] = float(close_arr[j])
            elif codes:
                prices[codes[0]] = float(close_arr[start])
            return prices

        # ── 5. Main bar loop ────────────────────────────────────────

        start_bar: int = 0
        if self.checkpoint:
            start_bar = self.checkpoint.get("bar_index", 0)
            logger.info("Resuming from bar %d", start_bar)

        current_date: Optional[str] = None
        progress_interval: int = max(1, total_bars // 200)  # ~0.5% granularity

        for i in range(start_bar, total_bars):
            # ── Preemption check ────────────────────────────────
            if (
                i > start_bar
                and i % checkpoint_interval == 0
                and (
                    (preempt_event is not None and preempt_event.is_set())
                    or (should_stop is not None and should_stop())
                )
            ):
                logger.info(
                    "Preemption requested at bar %d/%d, saving checkpoint",
                    i, total_bars,
                )
                # Settle any pending day before checkpointing.
                if current_date:
                    close_prices = _fast_close_prices(current_date)
                    account.settle(current_date, close_prices)

                return {
                    "status": "PREEMPTED",
                    "checkpoint": {
                        "bar_index": i,
                        "account_state": account.snapshot(),
                        "data_info": {
                            "codes": codes,
                            "start_date": start_date,
                            "end_date": end_date,
                            "total_bars": total_bars,
                        },
                    },
                }

            # ── Progress reporting ──────────────────────────────
            if progress_callback and i % progress_interval == 0:
                progress_callback(i, total_bars)

            # ── Get current bar ─────────────────────────────────
            bar_date = str(_dates[i])

            # ── Daily settlement on date change ─────────────────
            if current_date is not None and bar_date != current_date:
                close_prices = _fast_close_prices(current_date)
                account.settle(current_date, close_prices)
                strategy.on_daily_settle(account, current_date)

            current_date = bar_date

            # ── Strategy execution ──────────────────────────────
            bar = {col: _arrays[col][i] for col in _col_names}
            orders = strategy.on_bar(bar, account)

            if not orders:
                continue

            for order in orders:
                direction = order.get("direction", "").upper()
                order_code = order.get("code", "")
                order_price = float(order.get("price", 0))
                order_volume = int(order.get("volume", 0))

                if direction == "BUY":
                    account.buy(order_code, order_price, order_volume, bar_date)
                elif direction == "SELL":
                    account.sell(order_code, order_price, order_volume, bar_date)
                else:
                    logger.warning(
                        "Unknown order direction '%s' at bar %d", direction, i
                    )

        # ── 6. Final settlement ─────────────────────────────────────

        if current_date and total_bars > 0:
            close_prices = _fast_close_prices(current_date)
            account.settle(current_date, close_prices)
            strategy.on_daily_settle(account, current_date)

        # ── 7. Report completion ────────────────────────────────────

        if progress_callback:
            progress_callback(total_bars, total_bars)

        elapsed = time.monotonic() - t0
        logger.info(
            "Backtest complete: %d bars in %.2fs (%.0f bars/sec), equity=%.2f",
            total_bars, elapsed, total_bars / elapsed if elapsed > 0 else 0,
            account.total_equity,
        )

        return {
            "status": "SUCCESS",
            "result": collect_result(account, self.config),
        }
