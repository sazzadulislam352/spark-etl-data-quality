# Spark ETL with Data-Quality Checks

A batch ETL job written in **Apache Spark (PySpark)** that processes
~500k retail point-of-sale transactions: it cleans dirty source data,
enriches it against a product dimension, runs a battery of **data-quality
checks** with a pass/fail report, and writes curated **Parquet** output
partitioned by date. The dataset is generated locally by a bundled script,
so the whole project runs offline on a laptop — no cluster required.

## Why this project

Real source data is dirty: duplicate rows, null keys, negative quantities,
prices of 0 or 99,999. This job treats those as first-class concerns —
every cleaning step counts what it dropped, and a data-quality gate can
fail the job (exit code 1) before bad data reaches downstream consumers.

## Architecture

```mermaid
flowchart LR
    A[generate_data.py<br/>synthetic transactions CSV<br/>~500k rows + known defects] --> B[EXTRACT<br/>explicit schema read]
    P[products.csv<br/>dimension] --> B
    B --> C[CLEAN<br/>dedupe, validity filters,<br/>customer imputation]
    C --> D[DATA-QUALITY CHECKS<br/>retention, uniqueness, nulls,<br/>ranges, referential integrity]
    D -->|dq_report.json| R[Pass/Fail report]
    C --> E[TRANSFORM<br/>line_total, broadcast join<br/>to products, daily aggregates]
    E --> F[(Parquet output<br/>partitioned by<br/>transaction_date)]
    E --> G[(Daily revenue by<br/>category - Parquet)]
```

## Project layout

```
spark-etl-data-quality/
├── generate_data.py   # synthetic data generator (stdlib only, streams to disk)
├── etl_job.py         # the PySpark ETL + data-quality job
├── requirements.txt   # pyspark
└── data/              # generated data + outputs (git-ignored)
```

## Run it

Requires Python 3.10+ and a Java runtime (Spark runs on the JVM —
e.g. `sudo apt install openjdk-17-jre-headless` on Debian/Ubuntu, or any
JDK 11/17). Verified end-to-end in this repo with Python 3.12,
PySpark 4.3 and OpenJDK 17.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 1. Generate the dataset (500k rows by default; --rows 20000 for a quick run)
python generate_data.py
#    wrote 102 products -> data/products.csv
#    wrote ~502,000 transaction rows -> data/transactions.csv
#    injected defects (the ETL job must catch these):
#      duplicates / null_customer / null_price / bad_quantity / bad_price ...

# 2. Run the ETL job
python etl_job.py \
    --input data/transactions.csv \
    --products data/products.csv \
    --output data/curated/transactions \
    --report data/dq_report.json
```

Outputs:

| Output | Contents |
|---|---|
| `data/curated/transactions/` | Cleaned, enriched transactions in Parquet, partitioned by `transaction_date` |
| `data/curated/daily_category_revenue/` | Daily revenue / units / transaction count per product category |
| `data/dq_report.json` | Machine-readable data-quality report (also printed to stdout) |

## What the job does

1. **Extract** — reads the CSV with an *explicit* schema (no fragile
   schema inference) and the products dimension.
2. **Clean** — drops exact duplicate rows; drops rows with non-positive
   quantity, out-of-range or null `unit_price`, or null keys; imputes
   missing `customer_id` with a `-1` "unknown" sentinel so revenue is
   never silently understated. Each step logs how many rows it removed.
3. **Transform** — derives `transaction_date` and
   `line_total = quantity * unit_price * (1 - discount)`, enriches each
   transaction with product `category`/`department` through a broadcast
   join, and aggregates daily revenue by category.
4. **Quality gate** — runs the checks below over the cleaned data and
   writes `dq_report.json`. With `--fail-on-dq` (the default) the job
   exits 1 if any check fails, so a scheduler such as Airflow can stop
   the pipeline.
5. **Load** — writes Parquet partitioned by `transaction_date`, the
   standard layout for fast date-filtered analytics queries.

## Data-quality checks

| Check | Rule |
|---|---|
| `row_count_retention` | cleaned rows ≥ 95% of raw rows |
| `unique_transaction_id` | 0 duplicate transaction ids after cleaning |
| `no_nulls_<column>` | 0 nulls in `transaction_id`, `product_id`, `unit_price`, `quantity` |
| `quantity_positive` | minimum quantity ≥ 1 |
| `unit_price_in_range` | all prices within [0.01, 10000] |
| `referential_integrity_products` | ≥ 99.9% of transactions match a product |
| `raw_duplicates_detected` | informational: duplicates found in the raw extract |

## Sample data-quality report

From a real run of the job on the generated dataset (20,094 raw rows,
smoke-test size; the same job runs unchanged at 500k rows):

```
raw transactions loaded: 20,094
cleaning stats:
  exact_duplicate_rows_dropped     94
  invalid_quantity_dropped         59
  invalid_unit_price_dropped       123
  null_key_rows_dropped            0

================ DATA QUALITY REPORT ================
[PASS] row_count_retention              actual=0.9863   threshold=>= 0.95   raw=20,094, cleaned=19,818
[PASS] unique_transaction_id            actual=0        threshold=0 duplicate ids
[PASS] no_nulls_transaction_id          actual=0        threshold=0
[PASS] no_nulls_product_id              actual=0        threshold=0
[PASS] no_nulls_unit_price              actual=0        threshold=0
[PASS] no_nulls_quantity                actual=0        threshold=0
[PASS] quantity_positive                actual=1        threshold=>= 1
[PASS] unit_price_in_range              actual=[10.23, 1846.07]  threshold=[0.01, 10000.0]
[PASS] referential_integrity_products   actual=1.0      threshold=>= 0.999  0 transactions reference an unknown product
[PASS] raw_duplicates_detected          actual=94       threshold=informational
=====================================================
OVERALL: PASS
```

The cleaning counts reconcile exactly with the defects the generator
injected (94 duplicates, 59 bad quantities, 79 null + 44 out-of-range
prices = 123 price drops; the 200 null customers were imputed, not
dropped). The curated output lands as 365 `transaction_date=` Parquet
partitions, and the aggregate looks like:

```
|transaction_date|category   |transactions|units_sold|revenue|
|2025-01-01      |Accessories|6           |19        |1531.02|
|2025-01-01      |Computers  |6           |9         |8938.42|
|2025-01-01      |Furniture  |10          |16        |4744.76|
...
```

## What I learned / Skills

- **Apache Spark / PySpark**: SparkSession management, DataFrame API,
  explicit schemas, caching, broadcast joins, aggregations, partitioning
  shuffle behaviour.
- **ETL engineering**: extract/clean/transform/load structure, idempotent
  overwrite loads, counting and logging every rejected row instead of
  silently dropping data.
- **Data quality**: designing measurable quality checks (completeness,
  uniqueness, validity ranges, referential integrity, retention),
  pass/fail gating, JSON quality reports suitable for pipeline alerting.
- **Parquet & partitioning**: columnar output partitioned by date for
  efficient downstream analytics.
- **Python**: streaming synthetic data generation at scale with the
  standard library, CLI design with argparse, exit-code contracts for
  schedulers.

## Notes

- All data is synthetic and generated locally; defect rates are deliberate
  and documented in `generate_data.py` so the cleaning and quality steps
  can be verified against known ground truth.
- `data/` is git-ignored and fully recreated by the commands above.
