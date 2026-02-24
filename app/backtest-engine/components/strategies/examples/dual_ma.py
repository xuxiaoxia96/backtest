"""Dual Moving Average Crossover strategy.

Generates buy signals on a golden cross (fast MA crosses above slow MA)
and sell signals on a death cross (fast MA crosses below slow MA).
Operates independently per stock code when multiple codes are present.
"""

import logging
from collections import defaultdict
from typing import Any

from backtest_engine.components.strategies.base import BacktestStrategy

logger = logging.getLogger(__name__)


class DualMAStrategy(BacktestStrategy):
    """Dual moving average crossover strategy.

    Maintains internal rolling buffers for fast and slow simple moving
    averages.  When the fast MA crosses above the slow MA (golden
    cross), a BUY order is generated.  When the fast MA crosses below
    the slow MA (death cross), a SELL order is generated for the full
    position.

    Parameters:
        fast_period: Number of bars for the fast (short) SMA.
        slow_period: Number of bars for the slow (long) SMA.
        volume: Number of shares per trade.
    """

    name: str = "dual_ma"
    description: str = (
        "Dual moving average crossover: BUY on golden cross, SELL on death cross."
    )
    parallelizable: bool = True  # per-code buffers, no cross-code dependency
    param_schema: list[dict] = [
        {
            "name": "fast_period",
            "type": "int",
            "default": 5,
            "description": "Fast (short) moving average period",
            "required": False,
        },
        {
            "name": "slow_period",
            "type": "int",
            "default": 20,
            "description": "Slow (long) moving average period",
            "required": False,
        },
        {
            "name": "volume",
            "type": "int",
            "default": 100,
            "description": "Number of shares per trade",
            "required": False,
        },
    ]

    def __init__(self, params: dict) -> None:
        super().__init__(params)

        self._fast_period: int = int(self.params.get("fast_period", 5))
        self._slow_period: int = int(self.params.get("slow_period", 20))
        self._volume: int = int(self.params.get("volume", 100))

        if self._fast_period >= self._slow_period:
            raise ValueError(
                f"fast_period ({self._fast_period}) must be less than "
                f"slow_period ({self._slow_period})"
            )

        # Per-code close price buffers for MA computation.
        # Using a list as a rolling window (bounded to slow_period).
        self._close_buffers: dict[str, list[float]] = defaultdict(list)

        # Track previous crossover state per code to detect transitions.
        # True = fast > slow (bullish), False = fast <= slow (bearish).
        self._prev_bullish: dict[str, bool | None] = defaultdict(lambda: None)

    def on_init(self, account: Any) -> None:
        """Reset internal state."""
        self._close_buffers.clear()
        self._prev_bullish.clear()
        logger.info(
            "DualMAStrategy initialised: fast=%d, slow=%d, volume=%d",
            self._fast_period, self._slow_period, self._volume,
        )

    def on_bar(self, bar: Any, account: Any) -> list[dict]:
        """Process one OHLCV bar and return any orders.

        Args:
            bar: pandas Series with at least 'close' and 'code' fields.
            account: The Account instance.

        Returns:
            List of order dicts (may be empty).
        """
        code: str = str(bar.get("code", "default"))
        close: float = float(bar["close"])

        # Append to rolling buffer
        buf = self._close_buffers[code]
        buf.append(close)

        # Keep buffer bounded to slow_period to avoid unbounded growth.
        if len(buf) > self._slow_period:
            buf.pop(0)

        # Not enough data to compute the slow MA yet.
        if len(buf) < self._slow_period:
            return []

        # Compute simple moving averages.
        fast_ma = sum(buf[-self._fast_period:]) / self._fast_period
        slow_ma = sum(buf) / self._slow_period

        is_bullish = fast_ma > slow_ma
        prev = self._prev_bullish[code]
        self._prev_bullish[code] = is_bullish

        orders: list[dict] = []

        if prev is None:
            # First observation after buffer is full; no signal yet.
            return orders

        # Golden cross: was bearish, now bullish -> BUY
        if is_bullish and not prev:
            orders.append({
                "code": code,
                "direction": "BUY",
                "price": close,
                "volume": self._volume,
            })
            logger.debug(
                "Golden cross %s: fast_ma=%.2f > slow_ma=%.2f, BUY x%d @ %.2f",
                code, fast_ma, slow_ma, self._volume, close,
            )

        # Death cross: was bullish, now bearish -> SELL entire position
        elif not is_bullish and prev:
            pos = account.positions.get(code)
            sell_volume = pos.volume if pos and pos.volume > 0 else 0
            if sell_volume > 0:
                orders.append({
                    "code": code,
                    "direction": "SELL",
                    "price": close,
                    "volume": sell_volume,
                })
                logger.debug(
                    "Death cross %s: fast_ma=%.2f <= slow_ma=%.2f, SELL x%d @ %.2f",
                    code, fast_ma, slow_ma, sell_volume, close,
                )

        return orders

    def on_daily_settle(self, account: Any, date: str) -> None:
        """Optional end-of-day hook (no-op for this strategy)."""
        pass
