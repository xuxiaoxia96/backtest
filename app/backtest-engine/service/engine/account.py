"""Account and position management for backtesting.

Implements a simplified QIFI-style account model that tracks cash,
positions, trades, equity curve, and daily P&L.  Supports buy/sell
order execution with configurable commission and slippage, as well as
daily settlement and state serialisation for checkpointing.
"""

import logging
from dataclasses import dataclass, field
from typing import Optional

logger = logging.getLogger(__name__)


@dataclass
class Position:
    """Represents a holding in a single instrument.

    Attributes:
        code: Instrument code (e.g. "600519").
        volume: Number of shares held (always >= 0).
        cost: Average cost per share.
    """

    code: str
    volume: int = 0
    cost: float = 0.0

    @property
    def market_value(self) -> float:
        """Estimated market value at cost (no current price known)."""
        return self.cost * self.volume


class Account:
    """Simplified QIFI-style account for backtesting.

    Tracks cash balance, positions, executed trades, the equity curve,
    and daily P&L.  Provides buy/sell execution with slippage and
    commission modelling, daily settlement, and checkpoint serialisation.

    Args:
        init_cash: Starting cash balance.
        commission_rate: Commission as a fraction of trade amount
                         (default 0.0003, i.e. 3 bps).
        slippage: Proportional slippage applied to the execution price
                  (default 0.0).
    """

    def __init__(
        self,
        init_cash: float,
        commission_rate: float = 0.0003,
        slippage: float = 0.0,
    ) -> None:
        self.init_cash: float = init_cash
        self.cash: float = init_cash
        self.commission_rate: float = commission_rate
        self.slippage: float = slippage

        self.positions: dict[str, Position] = {}
        self.trades: list[dict] = []
        self.equity_curve: list[dict] = []  # [{date, equity}]
        self.daily_pnl: list[dict] = []     # [{date, pnl}]
        self._prev_equity: float = init_cash

    # ── Order execution ──────────────────────────────────────────────

    def buy(
        self,
        code: str,
        price: float,
        volume: int,
        date: str,
    ) -> Optional[dict]:
        """Execute a buy order.

        Applies slippage to the price, computes commission, and debits
        cash.  Updates or creates the position using average-cost
        accounting.

        Args:
            code: Instrument code.
            price: Market price per share.
            volume: Number of shares to buy (must be > 0).
            date: Trade date string (YYYY-MM-DD).

        Returns:
            A trade dict if the order was filled, or None if the
            account has insufficient cash.
        """
        if volume <= 0:
            logger.warning("Buy volume must be positive, got %d", volume)
            return None

        actual_price = price * (1.0 + self.slippage)
        amount = actual_price * volume
        commission = amount * self.commission_rate
        total_cost = amount + commission

        if total_cost > self.cash:
            logger.debug(
                "Insufficient cash for BUY %s x%d @ %.2f (need %.2f, have %.2f)",
                code, volume, actual_price, total_cost, self.cash,
            )
            return None

        # Debit cash
        self.cash -= total_cost

        # Update position with weighted average cost
        pos = self.positions.get(code)
        if pos is None:
            pos = Position(code=code)
            self.positions[code] = pos

        if pos.volume > 0:
            # Weighted average cost: (old_cost * old_vol + new_amount) / new_vol
            new_volume = pos.volume + volume
            pos.cost = (pos.cost * pos.volume + amount) / new_volume
            pos.volume = new_volume
        else:
            pos.volume = volume
            pos.cost = actual_price

        trade = {
            "code": code,
            "direction": "BUY",
            "price": actual_price,
            "volume": volume,
            "amount": amount,
            "commission": commission,
            "date": date,
        }
        self.trades.append(trade)

        logger.debug(
            "BUY %s x%d @ %.2f (commission=%.2f, cash=%.2f)",
            code, volume, actual_price, commission, self.cash,
        )
        return trade

    def sell(
        self,
        code: str,
        price: float,
        volume: int,
        date: str,
    ) -> Optional[dict]:
        """Execute a sell order.

        Applies slippage to the price, computes commission, and credits
        cash.  Reduces the position volume; removes the position
        entirely when it reaches zero.

        Args:
            code: Instrument code.
            price: Market price per share.
            volume: Number of shares to sell (must be > 0).
            date: Trade date string (YYYY-MM-DD).

        Returns:
            A trade dict if the order was filled, or None if the
            account holds insufficient shares of the given code.
        """
        if volume <= 0:
            logger.warning("Sell volume must be positive, got %d", volume)
            return None

        pos = self.positions.get(code)
        if pos is None or pos.volume < volume:
            held = pos.volume if pos else 0
            logger.debug(
                "Insufficient position for SELL %s x%d (held=%d)",
                code, volume, held,
            )
            return None

        actual_price = price * (1.0 - self.slippage)
        amount = actual_price * volume
        commission = amount * self.commission_rate

        # Credit cash
        self.cash += amount - commission

        # Reduce position
        pos.volume -= volume
        if pos.volume == 0:
            del self.positions[code]

        trade = {
            "code": code,
            "direction": "SELL",
            "price": actual_price,
            "volume": volume,
            "amount": amount,
            "commission": commission,
            "date": date,
        }
        self.trades.append(trade)

        logger.debug(
            "SELL %s x%d @ %.2f (commission=%.2f, cash=%.2f)",
            code, volume, actual_price, commission, self.cash,
        )
        return trade

    # ── Daily settlement ─────────────────────────────────────────────

    def settle(self, date: str, close_prices: dict[str, float]) -> None:
        """Perform end-of-day settlement.

        Computes total equity (cash + mark-to-market position value)
        and records the equity curve point and daily P&L.

        Args:
            date: Settlement date string (YYYY-MM-DD).
            close_prices: Mapping of code -> closing price for the day.
        """
        position_value = 0.0
        for code, pos in self.positions.items():
            px = close_prices.get(code)
            if px is not None:
                position_value += px * pos.volume
            else:
                # Fall back to cost if no closing price available.
                position_value += pos.cost * pos.volume
                logger.warning(
                    "No close price for %s on %s; using cost %.2f",
                    code, date, pos.cost,
                )

        equity = self.cash + position_value
        pnl = equity - self._prev_equity

        self.equity_curve.append({"date": date, "equity": equity})
        self.daily_pnl.append({"date": date, "pnl": pnl})
        self._prev_equity = equity

        logger.debug(
            "Settle %s: equity=%.2f, pnl=%.2f, cash=%.2f, positions=%d",
            date, equity, pnl, self.cash, len(self.positions),
        )

    # ── Properties ───────────────────────────────────────────────────

    @property
    def total_equity(self) -> float:
        """Current total equity (last settled value)."""
        return self._prev_equity

    # ── Checkpoint serialisation ─────────────────────────────────────

    def snapshot(self) -> dict:
        """Serialise the account state for checkpointing.

        Returns:
            A dict containing all state necessary to restore the
            account in a resumed backtest run.
        """
        return {
            "cash": self.cash,
            "positions": {
                code: {"volume": p.volume, "cost": p.cost}
                for code, p in self.positions.items()
            },
            "trades_count": len(self.trades),
            "equity_curve_len": len(self.equity_curve),
            "_prev_equity": self._prev_equity,
        }

    def restore(self, state: dict) -> None:
        """Restore account state from a checkpoint snapshot.

        Args:
            state: A dict previously returned by :meth:`snapshot`.
        """
        self.cash = state["cash"]
        self._prev_equity = state["_prev_equity"]

        self.positions.clear()
        for code, pos_data in state.get("positions", {}).items():
            self.positions[code] = Position(
                code=code,
                volume=pos_data["volume"],
                cost=pos_data["cost"],
            )

        logger.info(
            "Account restored: cash=%.2f, positions=%d, prev_equity=%.2f",
            self.cash, len(self.positions), self._prev_equity,
        )

    def __repr__(self) -> str:
        return (
            f"Account(cash={self.cash:.2f}, "
            f"positions={len(self.positions)}, "
            f"trades={len(self.trades)}, "
            f"equity={self._prev_equity:.2f})"
        )
