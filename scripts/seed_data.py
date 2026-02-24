#!/usr/bin/env python3
"""Generate synthetic OHLCV test data for backtesting.

Creates realistic-looking daily OHLCV data for a configurable set of stock
codes using a geometric random walk with drift.  Output is written as CSV
files to the specified directory (one file per code).

Usage:
    python scripts/seed_data.py
    python scripts/seed_data.py --output-dir /tmp/csv_data
    python scripts/seed_data.py --codes 600519 000858 --start 2021-01-04
"""

import argparse
import logging
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

# ── Default parameters ────────────────────────────────────────────────────

DEFAULT_CODES: list[str] = ["600519", "000858", "000001"]
DEFAULT_START_DATE: str = "2020-01-02"
DEFAULT_END_DATE: str = "2024-12-31"
DEFAULT_OUTPUT_DIR: str = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "csv"
)

# Base starting prices for the default codes (CNY).
BASE_PRICES: dict[str, float] = {
    "600519": 1100.0,   # Moutai-like
    "000858": 120.0,    # Wuliangye-like
    "000001": 14.0,     # Ping An-like
}

# Annual drift and volatility for the geometric random walk.
ANNUAL_DRIFT: float = 0.06      # ~6 % annual drift
ANNUAL_VOLATILITY: float = 0.25  # ~25 % annual volatility


# ── Helpers ───────────────────────────────────────────────────────────────

def _generate_trading_days(start: str, end: str) -> pd.DatetimeIndex:
    """Return a DatetimeIndex of approximate trading days (Mon-Fri)."""
    all_days = pd.date_range(start=start, end=end, freq="B")  # business days
    return all_days


def _generate_ohlcv(
    trading_days: pd.DatetimeIndex,
    start_price: float,
    annual_drift: float = ANNUAL_DRIFT,
    annual_volatility: float = ANNUAL_VOLATILITY,
    seed: int | None = None,
) -> pd.DataFrame:
    """Generate synthetic OHLCV data using a geometric random walk.

    The close-to-close price series follows:

        S(t+1) = S(t) * exp((mu - sigma^2/2)*dt + sigma*sqrt(dt)*Z)

    Intraday OHLC is derived by simulating a simple intraday random walk
    between the previous close and the new close.

    Args:
        trading_days: DatetimeIndex of trading dates.
        start_price: Initial price on the first day.
        annual_drift: Annualised drift (mu).
        annual_volatility: Annualised volatility (sigma).
        seed: Optional RNG seed for reproducibility.

    Returns:
        DataFrame with columns: date, open, high, low, close, volume.
    """
    rng = np.random.default_rng(seed)
    n = len(trading_days)

    dt = 1.0 / 252.0  # one trading day
    mu = annual_drift
    sigma = annual_volatility

    # Generate log-normal returns
    log_returns = (mu - 0.5 * sigma ** 2) * dt + sigma * np.sqrt(dt) * rng.standard_normal(n)

    # Build the close price series
    close = np.empty(n, dtype=np.float64)
    close[0] = start_price
    for i in range(1, n):
        close[i] = close[i - 1] * np.exp(log_returns[i])

    # Derive open, high, low from close prices
    # Open: previous close with a small gap
    open_price = np.empty(n, dtype=np.float64)
    open_price[0] = start_price * (1.0 + rng.normal(0, 0.002))
    for i in range(1, n):
        gap = rng.normal(0, 0.003)
        open_price[i] = close[i - 1] * (1.0 + gap)

    # Intraday range: simulate high/low around the open-close range
    high = np.empty(n, dtype=np.float64)
    low = np.empty(n, dtype=np.float64)
    for i in range(n):
        bar_max = max(open_price[i], close[i])
        bar_min = min(open_price[i], close[i])
        spread = bar_max - bar_min if bar_max > bar_min else bar_max * 0.005

        # High is above bar_max by a random fraction of the spread
        high[i] = bar_max + abs(rng.normal(0, 0.5)) * spread
        # Low is below bar_min by a random fraction
        low[i] = bar_min - abs(rng.normal(0, 0.5)) * spread

        # Ensure low is positive
        low[i] = max(low[i], bar_min * 0.98)

    # Volume: base volume with some variation
    base_volume = 5_000_000 if start_price < 50 else (2_000_000 if start_price < 200 else 500_000)
    volume = rng.lognormal(
        mean=np.log(base_volume),
        sigma=0.5,
        size=n,
    ).astype(np.int64)

    # Round prices to 2 decimal places
    df = pd.DataFrame({
        "date": trading_days.strftime("%Y-%m-%d"),
        "open": np.round(open_price, 2),
        "high": np.round(high, 2),
        "low": np.round(low, 2),
        "close": np.round(close, 2),
        "volume": volume,
    })

    return df


# ── Main ──────────────────────────────────────────────────────────────────

def generate_seed_data(
    codes: list[str],
    start_date: str,
    end_date: str,
    output_dir: str,
) -> list[str]:
    """Generate and save synthetic OHLCV CSV files.

    Args:
        codes: Stock codes to generate data for.
        start_date: Start date string (YYYY-MM-DD).
        end_date: End date string (YYYY-MM-DD).
        output_dir: Directory to write CSV files to.

    Returns:
        List of file paths written.
    """
    os.makedirs(output_dir, exist_ok=True)

    trading_days = _generate_trading_days(start_date, end_date)
    logger.info(
        "Generating data for %d codes over %d trading days (%s to %s)",
        len(codes), len(trading_days), start_date, end_date,
    )

    written_files: list[str] = []

    for idx, code in enumerate(codes):
        start_price = BASE_PRICES.get(code, 50.0 + (hash(code) % 200))
        seed = 42 + idx  # deterministic per code

        df = _generate_ohlcv(
            trading_days=trading_days,
            start_price=start_price,
            seed=seed,
        )

        file_path = os.path.join(output_dir, f"{code}.csv")
        df.to_csv(file_path, index=False)
        written_files.append(file_path)

        logger.info(
            "Wrote %s: %d rows, price range %.2f - %.2f",
            file_path, len(df), df["close"].min(), df["close"].max(),
        )

    return written_files


def main() -> None:
    """CLI entry point."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )

    parser = argparse.ArgumentParser(
        description="Generate synthetic OHLCV test data for backtesting",
    )
    parser.add_argument(
        "--codes",
        nargs="+",
        default=DEFAULT_CODES,
        help=f"Stock codes to generate (default: {DEFAULT_CODES})",
    )
    parser.add_argument(
        "--start",
        type=str,
        default=DEFAULT_START_DATE,
        help=f"Start date YYYY-MM-DD (default: {DEFAULT_START_DATE})",
    )
    parser.add_argument(
        "--end",
        type=str,
        default=DEFAULT_END_DATE,
        help=f"End date YYYY-MM-DD (default: {DEFAULT_END_DATE})",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Output directory for CSV files (default: {DEFAULT_OUTPUT_DIR})",
    )
    args = parser.parse_args()

    files = generate_seed_data(
        codes=args.codes,
        start_date=args.start,
        end_date=args.end,
        output_dir=args.output_dir,
    )

    logger.info("Done. Generated %d files.", len(files))


if __name__ == "__main__":
    main()
