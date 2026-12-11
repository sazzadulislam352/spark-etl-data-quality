"""Generate a sizeable synthetic retail transactions dataset (offline).

Outputs, under ``data/`` by default:

    transactions.csv   ~500k point-of-sale transactions
    products.csv       product dimension (102 products)

The generator deliberately injects a realistic rate of dirty data so the
ETL job's cleaning and data-quality steps have something to catch:

    * exact duplicate rows            (~0.5%)
    * null customer_id                (~1.0%)
    * null unit_price                 (~0.4%)
    * negative / zero quantity        (~0.3%)
    * out-of-range unit_price         (~0.2%)

Only the Python standard library is used, and rows are streamed to disk,
so memory stays flat even for millions of rows.

    python generate_data.py                    # 500k rows
    python generate_data.py --rows 20000       # quick smoke-test size
"""

from __future__ import annotations

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

CATEGORIES = {
    "Accessories": ["Wireless Mouse", "USB-C Hub", "Laptop Stand", "Webcam HD",
                    "Phone Case", "Power Bank", "USB-C Cable", "Docking Station"],
    "Displays": ["27in Monitor", "24in Monitor", "Curved Monitor 34in"],
    "Computers": ["Ultrabook 14", "Workstation 16", "Tablet 11in", "Mini PC"],
    "Audio": ["Noise-Cancel Headphones", "Bluetooth Speaker", "Soundbar"],
    "Furniture": ["Ergonomic Chair", "Standing Desk", "Desk Lamp", "Bookshelf"],
    "Storage": ["External SSD 1TB", "External HDD 4TB", "NAS 2-Bay", "SD Card 256GB"],
    "Networking": ["Wi-Fi Router", "Mesh Wi-Fi 3-Pack", "Switch 8-Port", "Access Point"],
    "Office": ["Laser Printer", "Document Scanner", "Shredder", "Whiteboard"],
}
DEPARTMENTS = {
    "Accessories": "Electronics", "Displays": "Electronics",
    "Computers": "Electronics", "Audio": "Electronics",
    "Furniture": "Home & Office", "Storage": "Electronics",
    "Networking": "Electronics", "Office": "Home & Office",
}
BASE_PRICES = {
    "Accessories": (9.99, 179.00), "Displays": (129.99, 549.99),
    "Computers": (299.00, 1799.00), "Audio": (29.99, 349.99),
    "Furniture": (34.50, 499.00), "Storage": (49.99, 289.00),
    "Networking": (39.99, 229.00), "Office": (59.99, 259.00),
}
PAYMENT_METHODS = ["card", "card", "card", "cash", "mobile_wallet", "gift_card"]
N_STORES = 25


def build_products(rng: random.Random) -> list[tuple[int, str, str, str, float]]:
    products = []
    pid = 0
    for category, names in CATEGORIES.items():
        lo, hi = BASE_PRICES[category]
        for name in names:
            for variant in ("", " Pro", " Lite"):
                pid += 1
                products.append((
                    pid, f"{name}{variant}", category,
                    DEPARTMENTS[category], round(rng.uniform(lo, hi), 2),
                ))
    return products


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=500_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out-dir", type=Path, default=Path("data"))
    args = parser.parse_args()

    rng = random.Random(args.seed)
    args.out_dir.mkdir(parents=True, exist_ok=True)

    products = build_products(rng)
    product_ids = [p[0] for p in products]
    list_price = {p[0]: p[4] for p in products}

    with (args.out_dir / "products.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["product_id", "product_name", "category", "department", "list_price"])
        writer.writerows(products)
    print(f"wrote {len(products):,} products -> {args.out_dir / 'products.csv'}")

    start = datetime(2025, 1, 1)
    span_seconds = int((datetime(2025, 12, 31, 23, 59, 59) - start).total_seconds())

    injected = {"duplicates": 0, "null_customer": 0, "null_price": 0,
                "bad_quantity": 0, "bad_price": 0}
    tx_path = args.out_dir / "transactions.csv"
    with tx_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["transaction_id", "transaction_ts", "store_id",
                         "product_id", "customer_id", "quantity",
                         "unit_price", "discount_pct", "payment_method"])
        last_row: list | None = None
        for txn_id in range(1, args.rows + 1):
            pid = rng.choice(product_ids)
            ts = start + timedelta(seconds=rng.randint(0, span_seconds))
            row = [
                txn_id,
                ts.strftime("%Y-%m-%d %H:%M:%S"),
                rng.randint(1, N_STORES),
                pid,
                rng.randint(1, 60_000),
                rng.choices([1, 2, 3, 4, 5], weights=[55, 25, 10, 6, 4])[0],
                round(list_price[pid] * rng.uniform(0.92, 1.05), 2),
                rng.choice([0, 0, 0, 5, 10, 15, 20]),
                rng.choice(PAYMENT_METHODS),
            ]
            # --- inject defects at known rates ---------------------------
            r = rng.random()
            if r < 0.010:
                row[4] = ""                       # null customer_id
                injected["null_customer"] += 1
            elif r < 0.014:
                row[6] = ""                       # null unit_price
                injected["null_price"] += 1
            elif r < 0.017:
                row[5] = rng.choice([0, -1, -3])  # bad quantity
                injected["bad_quantity"] += 1
            elif r < 0.019:
                row[6] = rng.choice([0.0, -9.99, 99_999.0])  # bad price
                injected["bad_price"] += 1

            writer.writerow(row)
            if last_row is not None and rng.random() < 0.005:
                writer.writerow(last_row)         # exact duplicate row
                injected["duplicates"] += 1
            last_row = row

    total_written = args.rows + injected["duplicates"]
    print(f"wrote {total_written:,} transaction rows -> {tx_path}")
    print("injected defects (the ETL job must catch these):")
    for kind, count in injected.items():
        print(f"  {kind:<15} {count:>7,}  ({count / total_written:.2%})")


if __name__ == "__main__":
    main()
