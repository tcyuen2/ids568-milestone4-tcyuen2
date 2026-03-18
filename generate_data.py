"""
generate_data.py — Synthetic Dataset Generator for Milestone 4
===============================================================
Generates reproducible synthetic e-commerce event data in Parquet format.

Usage:
    python generate_data.py --rows 10000000 --output data/ --seed 42
    python generate_data.py --rows 1000 --output test_data/ --seed 42   # quick test
"""

import argparse
import os
import time

import numpy as np
import pandas as pd


# ──────────────────────────────────────────────────────────
# CLI
# ──────────────────────────────────────────────────────────
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate synthetic ML pipeline data")
    parser.add_argument("--rows",       type=int, default=10_000_000,
                        help="Total number of rows to generate (default: 10M)")
    parser.add_argument("--output",     type=str, default="data/",
                        help="Output directory for Parquet files (default: data/)")
    parser.add_argument("--seed",       type=int, default=42,
                        help="Random seed for reproducibility (default: 42)")
    parser.add_argument("--partitions", type=int, default=10,
                        help="Number of output Parquet partition files (default: 10)")
    parser.add_argument("--skew",       type=float, default=0.0,
                        help="Fraction of rows to assign to a single user, simulating skew (0–1)")
    return parser.parse_args()


# ──────────────────────────────────────────────────────────
# Data generation
# ──────────────────────────────────────────────────────────
CATEGORIES = ["electronics", "clothing", "food", "books", "sports"]


def generate_batch(start_idx: int, size: int, seed: int, skew: float) -> pd.DataFrame:
    """
    Generate one batch of synthetic e-commerce purchase events.

    Parameters
    ----------
    start_idx : int   Starting row index for this batch.
    size      : int   Number of rows in this batch.
    seed      : int   NumPy seed for this batch (deterministic).
    skew      : float Fraction of rows forced to user_id=1 to simulate data skew.

    Returns
    -------
    pd.DataFrame
    """
    rng = np.random.default_rng(seed)

    # ── Raw columns ───────────────────────────────────────
    user_ids    = rng.integers(1, 100_001, size=size)
    product_ids = rng.integers(1, 10_001,  size=size)
    categories  = rng.choice(CATEGORIES, size=size)
    prices      = np.round(rng.uniform(1.0, 500.0, size=size), 2)
    quantities  = rng.integers(1, 11, size=size)
    ratings     = rng.choice([1.0, 2.0, 3.0, 4.0, 5.0], size=size)
    timestamps  = rng.integers(1_600_000_000, 1_700_000_000, size=size)  # epoch seconds

    # ── Simulate skew (optional) ──────────────────────────
    if skew > 0.0:
        skew_mask = rng.random(size=size) < skew
        user_ids[skew_mask] = 1  # force dominant user

    # ── Derived target columns ────────────────────────────
    revenue    = np.round(prices * quantities, 2)
    high_value = (revenue > 200).astype(np.int8)

    return pd.DataFrame({
        "row_id":     range(start_idx, start_idx + size),
        "user_id":    user_ids,
        "product_id": product_ids,
        "category":   categories,
        "price":      prices,
        "quantity":   quantities,
        "rating":     ratings,
        "timestamp":  timestamps,
        "revenue":    revenue,
        "high_value": high_value,
    })


# ──────────────────────────────────────────────────────────
# Entry point
# ──────────────────────────────────────────────────────────
def main() -> None:
    args = parse_args()
    os.makedirs(args.output, exist_ok=True)

    print(f"Generating {args.rows:,} rows  →  {os.path.abspath(args.output)}")
    print(f"Seed: {args.seed}  |  Partitions: {args.partitions}  |  Skew: {args.skew}")

    t0         = time.time()
    batch_size = max(args.rows // args.partitions, 1)

    for part in range(args.partitions):
        part_start = part * batch_size
        part_size  = (
            batch_size if part < args.partitions - 1
            else args.rows - part_start
        )
        part_seed  = args.seed + part  # deterministic per-partition seed

        df       = generate_batch(part_start, part_size, part_seed, args.skew)
        out_path = os.path.join(args.output, f"part-{part:05d}.parquet")
        df.to_parquet(out_path, index=False)
        print(f"  partition {part + 1:>2}/{args.partitions}: "
              f"{len(df):>10,} rows  →  {out_path}")

    elapsed = time.time() - t0
    rate    = args.rows / elapsed
    print(f"\nDone in {elapsed:.2f}s  ({rate:,.0f} rows/sec)")
    print(f"Output: {os.path.abspath(args.output)}")


if __name__ == "__main__":
    main()
