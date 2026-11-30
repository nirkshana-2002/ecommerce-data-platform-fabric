"""Check that the Olist CSV files are present and have the expected row counts."""
from pathlib import Path

import pandas as pd

RAW_DIR = Path(__file__).resolve().parents[1] / "local_data" / "olist_raw"

EXPECTED_ROWS = {
    "olist_orders_dataset.csv": 99441,
    "olist_order_items_dataset.csv": 112650,
    "olist_order_payments_dataset.csv": 103886,
    "olist_order_reviews_dataset.csv": 99224,
    "olist_customers_dataset.csv": 99441,
    "olist_products_dataset.csv": 32951,
    "olist_sellers_dataset.csv": 3095,
    "olist_geolocation_dataset.csv": 1000163,
    "product_category_name_translation.csv": 71,
}


def main() -> None:
    print(f"Looking in: {RAW_DIR}\n")
    for file_name, expected in EXPECTED_ROWS.items():
        path = RAW_DIR / file_name
        if not path.exists():
            print(f"MISSING   {file_name}")
            continue
        rows = len(pd.read_csv(path))
        status = "OK       " if rows == expected else "DIFFERENT"
        print(f"{status} {file_name}: {rows:,} rows (expected {expected:,})")


if __name__ == "__main__":
    main()
