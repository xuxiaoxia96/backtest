"""Base class for all backtest strategies.

Every custom strategy must subclass :class:`BacktestStrategy` and implement
the :meth:`on_bar` method.  The strategy receives price bars one at a time
and returns a (possibly empty) list of order dicts that the engine will
execute against the account.

Order dict format::

    {
        "code": "600519",
        "direction": "BUY" | "SELL",
        "price": 1500.0,
        "volume": 100,
    }
"""

from abc import ABC, abstractmethod
from typing import Any


class BacktestStrategy(ABC):
    """Abstract base class for backtest strategies.

    Subclasses must set the ``name`` class attribute and implement
    :meth:`on_bar`.

    Class attributes:
        name: Human-readable strategy identifier (used for lookup).
        description: Brief description of the strategy logic.
        param_schema: List of parameter definitions, each a dict with
                      keys: name, type, default, description, required.
    """

    name: str = "base"
    description: str = ""
    param_schema: list[dict] = []
    parallelizable: bool = False
    """Whether this strategy can be run independently per stock code.

    Set to ``True`` when the strategy maintains per-code state only
    (no cross-code dependencies such as pair-trading or index hedging).
    When ``True``, the executor may split a multi-code task into
    per-code sub-tasks and merge the results, achieving parallelism
    across symbols.
    """

    def __init__(self, params: dict) -> None:
        """Initialise the strategy with user-supplied parameters.

        Missing parameters are filled from defaults defined in
        ``param_schema``.  Extra parameters are kept as-is.

        Args:
            params: User-supplied parameter dict.
        """
        # Merge defaults from param_schema with supplied params.
        self.params: dict[str, Any] = {}
        schema_lookup = {p["name"]: p for p in self.param_schema}

        # Apply defaults first
        for pdef in self.param_schema:
            if "default" in pdef:
                self.params[pdef["name"]] = pdef["default"]

        # Override with user-supplied values
        self.params.update(params)

        # Validate required parameters
        for pdef in self.param_schema:
            if pdef.get("required", False) and pdef["name"] not in self.params:
                raise ValueError(
                    f"Required parameter '{pdef['name']}' missing for strategy '{self.name}'"
                )

    @abstractmethod
    def on_bar(self, bar: Any, account: Any) -> list[dict]:
        """Process a single price bar and return order instructions.

        This method is called once for each bar in the data.  The
        strategy should inspect the bar (a pandas Series with at least
        date, open, high, low, close, volume, and optionally code) and
        the current account state, then return a list of order dicts.

        Args:
            bar: A pandas Series representing one OHLCV bar.
            account: The :class:`backtest_engine.service.engine.account.Account` instance.

        Returns:
            A list of order dicts (may be empty).  Each dict must
            contain: code, direction ("BUY" or "SELL"), price, volume.
        """
        ...

    def on_init(self, account: Any) -> None:
        """Called once before the backtest loop starts.

        Override this method to perform any setup that requires access
        to the account (e.g. recording initial state).

        Args:
            account: The Account instance for this backtest run.
        """
        pass

    def on_daily_settle(self, account: Any, date: str) -> None:
        """Called at the end of each trading day after settlement.

        Override this method to perform end-of-day bookkeeping,
        logging, or state updates.

        Args:
            account: The Account instance.
            date: The date string (YYYY-MM-DD) that was just settled.
        """
        pass

    def get_info(self) -> dict:
        """Return strategy metadata for registration / API listing.

        Returns:
            Dict with name, description, param_schema, and current
            params.
        """
        return {
            "name": self.name,
            "description": self.description,
            "param_schema": self.param_schema,
            "params": self.params,
        }

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(name={self.name!r}, params={self.params})"
