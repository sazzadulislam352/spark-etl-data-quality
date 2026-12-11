"""PySpark ETL job with built-in data-quality checks.

Pipeline
--------
1. EXTRACT   Read raw retail transactions (CSV) with an explicit schema,
             plus the products dimension.
2. CLEAN     Drop exact duplicates, drop rows that fail hard rules
             (non-positive quantity, unit_price outside [0.01, 10000],
             null keys), impute unknown customers. Every dropped row is
             counted and logged — nothing disappears silently.
3. TRANSFORM Derive transaction_date and line_total, enrich with product
             category/department via a broadcast join, and build a
             daily revenue-by-category aggregate.
4. QUALITY   Run a battery of data-quality checks over the cleaned data
             (row-count retention, uniqueness, null thresholds, value
             ranges, referential integrity) and emit a pass/fail report
             as JSON + a human-readable summary.
5. LOAD      Write the curated transactions to Parquet partitioned by
             transaction_date, and the aggregate to Parquet.

Usage
-----
    python generate_data.py --rows 500000
    python etl_job.py \
        --input data/transactions.csv \
        --products data/products.csv \
        --output data/curated/transactions \
        --report data/dq_report.json

Exit code is 1 when any data-quality check FAILs (disable with
--no-fail-on-dq), so the job can gate a scheduler such as Airflow.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

TXN_SCHEMA = StructType([
    StructField("transaction_id", IntegerType(), False),
    StructField("transaction_ts", TimestampType(), True),
    StructField("store_id", IntegerType(), True),
    StructField("product_id", IntegerType(), False),
    StructField("customer_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("discount_pct", IntegerType(), True),
    StructField("payment_method", StringType(), True),
])

MIN_UNIT_PRICE = 0.01
MAX_UNIT_PRICE = 10_000.0
MIN_ROW_RETENTION = 0.95      # cleaned rows must be >= 95% of raw rows
MIN_REF_INTEGRITY = 0.999     # >= 99.9% of txns must match a product


# --------------------------------------------------------------------------
# Data-quality check helpers. Each returns a dict:
#   {name, status: PASS|FAIL, actual, threshold, details}
# --------------------------------------------------------------------------

def check(name: str, passed: bool, actual, threshold, details: str = "") -> dict:
    return {
        "name": name,
        "status": "PASS" if passed else "FAIL",
        "actual": actual,
        "threshold": threshold,
        "details": details,
    }


def run_quality_checks(raw_count: int, raw_df, clean_df, products_df) -> list[dict]:
    checks: list[dict] = []
    clean_count = clean_df.count()

    # 1. Row-count retention -------------------------------------------------
    retention = clean_count / raw_count if raw_count else 0.0
    checks.append(check(
        "row_count_retention", retention >= MIN_ROW_RETENTION,
        round(retention, 4), f">= {MIN_ROW_RETENTION}",
        f"raw={raw_count:,}, cleaned={clean_count:,}",
    ))

    # 2. No duplicate transaction_id -----------------------------------------
    distinct_ids = clean_df.select("transaction_id").distinct().count()
    checks.append(check(
        "unique_transaction_id", distinct_ids == clean_count,
        clean_count - distinct_ids, "0 duplicate ids",
    ))

    # 3. Null thresholds on key columns (must be 0 after cleaning) -----------
    for col in ("transaction_id", "product_id", "unit_price", "quantity"):
        nulls = clean_df.filter(F.col(col).isNull()).count()
        checks.append(check(f"no_nulls_{col}", nulls == 0, nulls, "0"))

    # 4. Value ranges ----------------------------------------------------------
    qty_min = clean_df.agg(F.min("quantity")).first()[0]
    checks.append(check(
        "quantity_positive", qty_min is not None and qty_min >= 1,
        qty_min, ">= 1",
    ))
    price_min, price_max = clean_df.agg(
        F.min("unit_price"), F.max("unit_price")).first()
    checks.append(check(
        "unit_price_in_range",
        price_min is not None and price_min >= MIN_UNIT_PRICE and price_max <= MAX_UNIT_PRICE,
        [price_min, price_max], f"[{MIN_UNIT_PRICE}, {MAX_UNIT_PRICE}]",
    ))

    # 5. Referential integrity vs products dimension -------------------------
    orphans = clean_df.join(products_df, on="product_id", how="left_anti").count()
    integrity = 1.0 - (orphans / clean_count if clean_count else 0.0)
    checks.append(check(
        "referential_integrity_products", integrity >= MIN_REF_INTEGRITY,
        round(integrity, 5), f">= {MIN_REF_INTEGRITY}",
        f"{orphans:,} transactions reference an unknown product",
    ))

    # 6. Raw-data defect visibility (informational, on the RAW frame) -------
    raw_dupes = raw_count - raw_df.dropDuplicates().count()
    checks.append(check(
        "raw_duplicates_detected", True, raw_dupes, "informational",
        "exact duplicate rows present in the raw extract",
    ))

    return checks


def print_report(checks: list[dict]) -> bool:
    print("\n================ DATA QUALITY REPORT ================")
    all_passed = True
    for c in checks:
        flag = "PASS" if c["status"] == "PASS" else "FAIL"
        all_passed &= c["status"] == "PASS"
        print(f"[{flag}] {c['name']:<32} actual={c['actual']!s:<18} "
              f"threshold={c['threshold']}  {c['details']}")
    print("=====================================================")
    print("OVERALL:", "PASS" if all_passed else "FAIL")
    return all_passed


# --------------------------------------------------------------------------
# ETL steps
# --------------------------------------------------------------------------

def clean_transactions(raw_df):
    """Return (cleaned_df, stats dict). Every removal is counted."""
    stats: dict[str, int] = {}
    df = raw_df

    before = df.count()
    df = df.dropDuplicates()
    stats["exact_duplicate_rows_dropped"] = before - df.count()

    before = df.count()
    df = df.filter(F.col("quantity").isNotNull() & (F.col("quantity") > 0))
    stats["invalid_quantity_dropped"] = before - df.count()

    before = df.count()
    df = df.filter(
        F.col("unit_price").isNotNull()
        & (F.col("unit_price") >= MIN_UNIT_PRICE)
        & (F.col("unit_price") <= MAX_UNIT_PRICE)
    )
    stats["invalid_unit_price_dropped"] = before - df.count()

    before = df.count()
    df = df.filter(F.col("transaction_id").isNotNull()
                   & F.col("product_id").isNotNull()
                   & F.col("transaction_ts").isNotNull())
    stats["null_key_rows_dropped"] = before - df.count()

    # Unknown customers are kept but flagged with the -1 sentinel so
    # revenue is never understated.
    df = df.withColumn("customer_id",
                       F.coalesce(F.col("customer_id"), F.lit(-1)))
    df = df.withColumn("discount_pct",
                       F.coalesce(F.col("discount_pct"), F.lit(0)))
    return df, stats


def transform(clean_df, products_df):
    enriched = (
        clean_df
        .withColumn("transaction_date", F.to_date("transaction_ts"))
        .withColumn(
            "line_total",
            F.round(F.col("quantity") * F.col("unit_price")
                    * (1 - F.col("discount_pct") / 100.0), 2),
        )
        .join(F.broadcast(products_df), on="product_id", how="left")
    )
    daily_category_revenue = (
        enriched.groupBy("transaction_date", "category")
        .agg(
            F.count("*").alias("transactions"),
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("line_total"), 2).alias("revenue"),
        )
        .orderBy("transaction_date", "category")
    )
    return enriched, daily_category_revenue


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="data/transactions.csv")
    parser.add_argument("--products", default="data/products.csv")
    parser.add_argument("--output", default="data/curated/transactions")
    parser.add_argument("--aggregate-output", default="data/curated/daily_category_revenue")
    parser.add_argument("--report", default="data/dq_report.json")
    parser.add_argument("--fail-on-dq", action=argparse.BooleanOptionalAction,
                        default=True,
                        help="exit 1 if any data-quality check fails")
    args = parser.parse_args()

    spark = (SparkSession.builder
             .appName("spark-etl-data-quality")
             .master("local[*]")
             .config("spark.sql.shuffle.partitions", "16")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    try:
        # EXTRACT ------------------------------------------------------------
        raw_df = (spark.read.schema(TXN_SCHEMA)
                  .option("header", True).csv(args.input))
        products_df = spark.read.option("header", True).option(
            "inferSchema", True).csv(args.products)
        raw_count = raw_df.count()
        print(f"raw transactions loaded: {raw_count:,}")

        # CLEAN --------------------------------------------------------------
        clean_df, stats = clean_transactions(raw_df)
        clean_df = clean_df.cache()
        print("cleaning stats:")
        for step, n in stats.items():
            print(f"  {step:<32} {n:,}")

        # QUALITY ------------------------------------------------------------
        checks = run_quality_checks(raw_count, raw_df, clean_df, products_df)
        all_passed = print_report(checks)

        report = {
            "job": "spark-etl-data-quality",
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "input": args.input,
            "raw_rows": raw_count,
            "cleaned_rows": clean_df.count(),
            "cleaning_stats": stats,
            "checks": checks,
            "overall_status": "PASS" if all_passed else "FAIL",
        }
        report_path = Path(args.report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print(f"report written -> {report_path}")

        # TRANSFORM + LOAD -----------------------------------------------------
        enriched, daily_revenue = transform(clean_df, products_df)
        (enriched.write.mode("overwrite")
         .partitionBy("transaction_date")
         .parquet(args.output))
        print(f"curated transactions written -> {args.output} "
              "(partitioned by transaction_date)")

        daily_revenue.write.mode("overwrite").parquet(args.aggregate_output)
        print(f"daily category revenue written -> {args.aggregate_output}")
        print("\nsample aggregate rows:")
        daily_revenue.show(10, truncate=False)

        if args.fail_on_dq and not all_passed:
            print("exiting 1: data-quality checks FAILED", file=sys.stderr)
            return 1
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
