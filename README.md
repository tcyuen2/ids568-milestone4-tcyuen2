# Milestone 4: Distributed Feature Engineering Pipeline
**Course:** MLOps — Module 5
**NetID:** [your_netid]

---

## Overview

PySpark-based distributed feature engineering pipeline that processes 10 M+ rows
of synthetic e-commerce data.  Includes:

- Reproducible synthetic data generation (seeded randomness)
- Local vs. distributed execution benchmarks
- Quantitative performance metrics (runtime, shuffle volume, memory)
- Optional streaming bonus: producer + consumer with tumbling windows

---

## Prerequisites

| Requirement | Version | Notes |
|-------------|---------|-------|
| Python | 3.9 + | |
| Java | 8 or 11 | Required by PySpark |
| pip packages | see below | `requirements.txt` |

### 1 — Install Java

```bash
# macOS (Homebrew)
brew install openjdk@11
export JAVA_HOME=$(brew --prefix openjdk@11)

# Ubuntu / Debian
sudo apt-get install -y openjdk-11-jdk

# Verify
java -version
```

### 2 — Install Python dependencies

```bash
pip install -r requirements.txt
```

### 3 — Verify PySpark

```bash
python -c "import pyspark; print('PySpark', pyspark.__version__)"
```

---

## Reproducing Results

### Step 1 — Generate data

```bash
# Quick sanity test (1 000 rows, ~1 second)
python generate_data.py --rows 1000 --output test_data/ --seed 42

# Full benchmark dataset (10 M rows, ~60–90 seconds)
python generate_data.py --rows 10000000 --output data/ --seed 42
```

### Step 2 — Run pipeline (local baseline)

```bash
python pipeline.py \
    --input    data/ \
    --output   output_local/ \
    --mode     local \
    --metrics-out metrics_local.json
```

### Step 3 — Run pipeline (distributed, 4 workers)

```bash
python pipeline.py \
    --input    data/ \
    --output   output_dist/ \
    --mode     distributed \
    --workers  4 \
    --metrics-out metrics_dist.json
```

### Step 4 — Verify reproducibility

Running `generate_data.py` twice with the same `--seed` must produce
byte-identical Parquet files:

```bash
python generate_data.py --rows 100 --seed 42 --output run1/
python generate_data.py --rows 100 --seed 42 --output run2/

python - <<'EOF'
import pandas as pd, os, sys

def load(d):
    return pd.concat(
        [pd.read_parquet(os.path.join(d, f)) for f in sorted(os.listdir(d))],
        ignore_index=True
    )

a, b = load("run1"), load("run2")
if a.equals(b):
    print("✓  Identical — reproducibility confirmed")
else:
    print("✗  MISMATCH — check seeding")
    sys.exit(1)
EOF
```

---

## CLI Reference

### generate_data.py

| Flag | Default | Description |
|------|---------|-------------|
| `--rows` | 10 000 000 | Total rows to generate |
| `--output` | `data/` | Output directory (Parquet) |
| `--seed` | 42 | Random seed (must be fixed for reproducibility) |
| `--partitions` | 10 | Number of output Parquet files |
| `--skew` | 0.0 | Fraction of rows forced to user_id=1 (0 = no skew) |

### pipeline.py

| Flag | Default | Description |
|------|---------|-------------|
| `--input` | *(required)* | Input Parquet directory |
| `--output` | *(required)* | Output Parquet directory |
| `--mode` | `local` | `local` (1 thread) or `distributed` (N threads) |
| `--workers` | 4 | Parallel workers in distributed mode |
| `--partitions` | 20 | Spark shuffle partitions |
| `--metrics-out` | `metrics.json` | JSON file for captured metrics |

---

## Output Schema

| Column | Source | Description |
|--------|--------|-------------|
| row_id, user_id, product_id, category | raw | Identifiers |
| price, quantity, rating, timestamp | raw | Purchase attributes |
| revenue, high_value | raw derived | price × quantity; flag if > $200 |
| log_price, log_revenue | feature | log1p-transformed |
| price_per_unit | feature | revenue / quantity |
| hour_of_day, day_of_week, is_weekend | feature | Temporal features from timestamp |
| user_total_orders, user_total_revenue | agg (shuffle) | Per-user purchase history |
| user_avg_rating, user_category_diversity | agg (shuffle) | Per-user engagement |
| user_max_order_value | agg (shuffle) | Per-user max spend |
| product_avg_rating, product_total_purchases | agg (shuffle) | Per-product stats |
| product_avg_price, product_price_stddev | agg (shuffle) | Per-product price distribution |
| user_purchase_rank | window | Rank of each purchase within user history |
| user_cumulative_revenue | window | Running total revenue per user |
| days_since_first_purchase | window | Days since user's first order |
| category_encoded | encoding | Ordinal: electronics=0 … sports=4 |

---

## Streaming Bonus (Optional)

```bash
# Run producer + consumer in separate terminals

# Terminal 1 — producer at low load
python producer.py --rate 100 --duration 60

# Terminal 2 — consumer (import shared queue via producer module)
python consumer.py

# Or run the combined load test at increasing rates:
#   python producer.py --rate 100   ...
#   python producer.py --rate 1000  ...
#   python producer.py --rate 10000 ...
```

See `STREAMING_REPORT.md` for full load-test results and failure analysis.

---

## Repository Structure

```
ids568-milestone4-[netid]/
├── pipeline.py             Required — distributed feature engineering
├── generate_data.py        Required — synthetic data generation
├── README.md               Required — this file
├── REPORT.md               Required — performance analysis + architecture
├── requirements.txt        Required — pinned dependencies
├── producer.py             Bonus  — streaming event producer
├── consumer.py             Bonus  — tumbling-window consumer
└── STREAMING_REPORT.md     Bonus  — streaming analysis + metrics
```

---

## Notes

- No hardcoded paths or environment-specific configuration exists anywhere in
  the codebase.  All paths are passed as CLI arguments.
- No external datasets are used — all data is synthetic and generated locally.
- No cloud-specific APIs or services are required.
- Results verified to be identical across macOS and Ubuntu with the same seed.
