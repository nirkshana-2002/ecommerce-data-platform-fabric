"""Split the Olist order data into one history load plus one file per day.

This simulates a source system that delivers files every day.
Output folder pattern (the same as the landing zone design):

    local_data/generated/landing/olist_files/<entity>/ingest_date=YYYY-MM-DD/<file>.csv

Rules:
- Rows up to and including CUTOFF go into one history file (the first full load).
- Rows after CUTOFF go into one file per day.
- orders, order_items and payments are dated by the order purchase date.
- reviews are dated by the review creation date, so some arrive late, like in real life.
"""
import shutil
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "local_data" / "olist_raw"
OUT_DIR = ROOT / "local_data" / "generated" / "landing" / "olist_files"
CUTOFF = pd.Timestamp("2018-06-30")


def read_raw(file_name: str) -> pd.DataFrame:
    """Read a CSV with every column as text, so values are kept exactly as delivered."""
    return pd.read_csv(RAW_DIR / file_name, dtype=str, keep_default_na=False)


def to_day(series: pd.Series) -> pd.Series:
    """Convert a text timestamp column to a date (time set to midnight)."""
    return pd.to_datetime(series).dt.normalize()


def write_part(df: pd.DataFrame, entity: str, ingest_date: pd.Timestamp, file_name: str) -> None:
    folder = OUT_DIR / entity / f"ingest_date={ingest_date:%Y-%m-%d}"
    folder.mkdir(parents=True, exist_ok=True)
    df.to_csv(folder / file_name, index=False)


def split_and_write(df: pd.DataFrame, entity: str, event_day: pd.Series) -> dict:
    """Write the history file and the daily files for one table, and return counts."""
    history = df[event_day <= CUTOFF]
    daily = df[event_day > CUTOFF]

    write_part(history, entity, CUTOFF, f"{entity}_history_{CUTOFF:%Y%m%d}.csv")

    daily_files = 0
    daily_rows = 0
    for day, part in daily.groupby(event_day[daily.index]):
        write_part(part, entity, day, f"{entity}_{day:%Y%m%d}.csv")
        daily_files += 1
        daily_rows += len(part)

    assert len(history) + daily_rows == len(df), f"Row count mismatch for {entity}"
    return {
        "entity": entity,
        "source_rows": len(df),
        "history_rows": len(history),
        "daily_files": daily_files,
        "daily_rows": daily_rows,
    }


def main() -> None:
    if OUT_DIR.exists():
        shutil.rmtree(OUT_DIR)  # generated data only, safe to rebuild

    orders = read_raw("olist_orders_dataset.csv")
    items = read_raw("olist_order_items_dataset.csv")
    payments = read_raw("olist_order_payments_dataset.csv")
    reviews = read_raw("olist_order_reviews_dataset.csv")

    order_day = to_day(orders["order_purchase_timestamp"])
    day_by_order = pd.Series(order_day.values, index=orders["order_id"])

    items_day = items["order_id"].map(day_by_order)
    payments_day = payments["order_id"].map(day_by_order)
    assert items_day.notna().all(), "Some order items have no matching order"
    assert payments_day.notna().all(), "Some payments have no matching order"

    results = [
        split_and_write(orders, "orders", order_day),
        split_and_write(items, "order_items", items_day),
        split_and_write(payments, "order_payments", payments_day),
        split_and_write(reviews, "order_reviews", to_day(reviews["review_creation_date"])),
    ]

    print(f"Output folder: {OUT_DIR}\n")
    print(f"{'entity':<16}{'source rows':>12}{'history rows':>14}{'daily files':>13}{'daily rows':>12}")
    for r in results:
        print(
            f"{r['entity']:<16}{r['source_rows']:>12,}{r['history_rows']:>14,}"
            f"{r['daily_files']:>13,}{r['daily_rows']:>12,}"
        )
    print("\nAll row counts add up. Done.")


if __name__ == "__main__":
    main()
