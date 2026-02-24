#!/usr/bin/env python3
"""Convert CSV data files to Parquet format.

Reads OHLCV CSV files from an input directory, standardises column names,
sorts by date, and writes Parquet files using the PyArrow engine for
efficient predicate-pushdown support during loading.

Usage:
    python scripts/csv_to_parquet.py
    python scripts/csv_to_parquet.py --input-dir data/csv --output-dir data/parquet
"""

import argparse
import logging
import os
import sys
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

# ── Default directories ──────────────────────────────────────────────────

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_INPUT_DIR: str = str(_PROJECT_ROOT / "data" / "csv")
DEFAULT_OUTPUT_DIR: str = str(_PROJECT_ROOT / "data" / "parquet")

# ── Canonical column names ───────────────────────────────────────────────

CANONICAL_COLUMNS: list[str] = ["date", "open", "high", "low", "close", "volume"]

# Common variations that should be mapped to canonical names.
COLUMN_ALIASES: dict[str, str] = {
    "Date": "date",
    "DATE": "date",
    "Open": "open",
    "OPEN": "open",
    "High": "high",
    "HIGH": "high",
    "Low": "low",
    "LOW": "low",
    "Close": "close",
    "CLOSE": "close",
    "Volume": "volume",
    "VOLUME": "volume",
    "vol": "volume",
    "Vol": "volume",
    "Adj Close": "adj_close",
    "adj_close": "adj_close",
}


# ── Conversion logic ─────────────────────────────────────────────────────

def _standardise_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Rename columns to canonical lowercase names.

    Args:
        df: Raw DataFrame loaded from CSV.

    Returns:
        DataFrame with standardised column names containing only
        the canonical OHLCV columns.

    Raises:
        ValueError: If a required canonical column is missing after
                    renaming.
    """
    rename_map = {}
    for col in df.columns:
        stripped = col.strip()
        if stripped in COLUMN_ALIASES:
            rename_map[col] = COLUMN_ALIASES[stripped]
        elif stripped.lower() in CANONICAL_COLUMNS:
            rename_map[col] = stripped.lower()

    df = df.rename(columns=rename_map)

    missing = [c for c in CANONICAL_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(
            f"Missing required columns after standardisation: {missing}. "
            f"Available columns: {list(df.columns)}"
        )

    return df[CANONICAL_COLUMNS]


def convert_csv_to_parquet(
    csv_path: str,
    output_dir: str,
) -> str:
    """Convert a single CSV file to Parquet.

    Args:
        csv_path: Path to the input CSV file.
        output_dir: Directory to write the output Parquet file.

    Returns:
        Path to the written Parquet file.
    """
    logger.info("Reading CSV: %s", csv_path)
    df = pd.read_csv(csv_path)

    # Standardise column names
    df = _standardise_columns(df)

    # Parse and sort by date
    df["date"] = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
    df = df.sort_values("date").reset_index(drop=True)

    # Ensure numeric types
    for col in ["open", "high", "low", "close"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce").astype("int64")

    # Build output path: same stem, .parquet extension
    stem = Path(csv_path).stem
    output_path = os.path.join(output_dir, f"{stem}.parquet")

    # Write using PyArrow for optimal predicate pushdown support.
    # Using row-group size of 50000 for a good balance between
    # pushdown granularity and read efficiency.
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(
        table,
        output_path,
        compression="snappy",
        row_group_size=50000,
        use_dictionary=True,
        write_statistics=True,
    )

    logger.info(
        "Wrote Parquet: %s (%d rows, %.1f KB)",
        output_path,
        len(df),
        os.path.getsize(output_path) / 1024,
    )
    return output_path


def convert_all(input_dir: str, output_dir: str) -> list[str]:
    """Convert all CSV files in a directory to Parquet.

    Args:
        input_dir: Directory containing CSV files.
        output_dir: Directory to write Parquet files.

    Returns:
        List of output Parquet file paths.
    """
    os.makedirs(output_dir, exist_ok=True)

    csv_files = sorted(Path(input_dir).glob("*.csv"))
    if not csv_files:
        logger.warning("No CSV files found in %s", input_dir)
        return []

    logger.info("Found %d CSV files in %s", len(csv_files), input_dir)

    output_files: list[str] = []
    for csv_file in csv_files:
        try:
            out = convert_csv_to_parquet(str(csv_file), output_dir)
            output_files.append(out)
        except Exception:
            logger.exception("Failed to convert %s", csv_file)

    return output_files


# ── CLI ───────────────────────────────────────────────────────────────────

def main() -> None:
    """CLI entry point."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )

    parser = argparse.ArgumentParser(
        description="Convert OHLCV CSV files to Parquet format",
    )
    parser.add_argument(
        "--input-dir",
        type=str,
        default=DEFAULT_INPUT_DIR,
        help=f"Input directory containing CSV files (default: {DEFAULT_INPUT_DIR})",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Output directory for Parquet files (default: {DEFAULT_OUTPUT_DIR})",
    )
    args = parser.parse_args()

    files = convert_all(args.input_dir, args.output_dir)
    logger.info("Done. Converted %d files.", len(files))


if __name__ == "__main__":
    main()
