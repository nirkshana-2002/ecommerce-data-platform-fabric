"""Generate the finance settlement feed as nested JSON files.

The finance system reports, per order, the payments it settled. The file for a day
holds the orders placed on that day. A few problems are injected on purpose, so the
reconciliation step later has something to find:

- missing:   the order is absent from the settlement feed
- mismatch:  the settled amount differs from the payment amount
- duplicate: the order appears twice in the same file

The list of injected problems is saved as an "answer key" so you can verify later
that your pipeline found them.
"""
import copy
import json
from collections import defaultdict

import numpy as np
import pandas as pd

from common import (
    ANSWER_KEYS,
    CUTOFF,
    LANDING_OUT,
    SEED,
    clear_entity,
    day_by_order,
    landing_folder,
    read_raw,
)

SOURCE_SYSTEM = "finance_settlement"
ENTITY = "settlements"
FEE_RATE = 0.025
MISSING_RATE = 0.003
MISMATCH_RATE = 0.004
DUPLICATE_RATE = 0.002


def build_order_records(payments: pd.DataFrame) -> list:
    """One record per order, with its payments as a nested list."""
    records = []
    for order_id, group in payments.groupby("order_id", sort=False):
        group = group.sort_values("seq")
        payment_list = []
        for row in group.itertuples():
            fee = round(row.amount * FEE_RATE, 2)
            payment_list.append(
                {
                    "payment_sequential": int(row.seq),
                    "method": row.payment_type,
                    "installments": int(row.installments),
                    "amount": round(row.amount, 2),
                    "fee": fee,
                    "net": round(row.amount - fee, 2),
                }
            )
        records.append(
            {
                "order_id": order_id,
                "payments": payment_list,
                "total_amount": round(float(group["amount"].sum()), 2),
                "_day": group["day"].iloc[0],
            }
        )
    return records


def write_file(records: list, ingest_date: pd.Timestamp, file_name: str) -> None:
    folder = landing_folder(SOURCE_SYSTEM, ENTITY, ingest_date)
    clean = [{k: v for k, v in r.items() if not k.startswith("_")} for r in records]
    for number, record in enumerate(clean, start=1):
        record["settlement_id"] = f"S-{ingest_date:%Y%m%d}-{number:06d}"
    document = {
        "source_system": SOURCE_SYSTEM,
        "batch_date": f"{ingest_date:%Y-%m-%d}",
        "currency": "BRL",
        "order_count": len(clean),
        "orders": clean,
    }
    with open(folder / file_name, "w", encoding="utf-8") as handle:
        json.dump(document, handle, ensure_ascii=False)


def main() -> None:
    clear_entity(SOURCE_SYSTEM, ENTITY)
    ANSWER_KEYS.mkdir(parents=True, exist_ok=True)

    orders = read_raw("olist_orders_dataset.csv")
    payments = read_raw("olist_order_payments_dataset.csv")
    order_day = day_by_order(orders)

    payments["day"] = payments["order_id"].map(order_day)
    assert payments["day"].notna().all(), "Some payments have no matching order"
    payments["amount"] = payments["payment_value"].astype(float)
    payments["installments"] = payments["payment_installments"].astype(int)
    payments["seq"] = payments["payment_sequential"].astype(int)

    records = build_order_records(payments)
    total = len(records)

    rng = np.random.default_rng(SEED)
    order_of_records = rng.permutation(total)
    n_missing = int(total * MISSING_RATE)
    n_mismatch = int(total * MISMATCH_RATE)
    n_duplicate = int(total * DUPLICATE_RATE)

    missing_idx = set(order_of_records[:n_missing])
    mismatch_idx = set(order_of_records[n_missing : n_missing + n_mismatch])
    duplicate_idx = set(order_of_records[n_missing + n_mismatch : n_missing + n_mismatch + n_duplicate])

    issues = []
    final_records = []
    for index, record in enumerate(records):
        if index in missing_idx:
            issues.append((record["order_id"], "missing"))
            continue
        if index in mismatch_idx:
            factor = 1 + rng.choice([-1, 1]) * rng.uniform(0.02, 0.15)
            first = record["payments"][0]
            old_amount = first["amount"]
            first["amount"] = round(old_amount * factor, 2)
            first["fee"] = round(first["amount"] * FEE_RATE, 2)
            first["net"] = round(first["amount"] - first["fee"], 2)
            record["total_amount"] = round(record["total_amount"] - old_amount + first["amount"], 2)
            issues.append((record["order_id"], "mismatch"))
        final_records.append(record)
        if index in duplicate_idx:
            final_records.append(copy.deepcopy(record))
            issues.append((record["order_id"], "duplicate"))

    records_by_day = defaultdict(list)
    for record in final_records:
        records_by_day[record["_day"]].append(record)

    history = []
    daily_files = 0
    daily_orders = 0
    for day in sorted(records_by_day):
        if day <= CUTOFF:
            history.extend(records_by_day[day])
        else:
            write_file(records_by_day[day], day, f"settlement_{day:%Y%m%d}.json")
            daily_files += 1
            daily_orders += len(records_by_day[day])
    write_file(history, CUTOFF, f"settlement_history_{CUTOFF:%Y%m%d}.json")

    answer_key = pd.DataFrame(issues, columns=["order_id", "issue_type"])
    answer_key.to_csv(ANSWER_KEYS / "settlement_injected_issues.csv", index=False)

    print(f"Output folder: {LANDING_OUT / SOURCE_SYSTEM / ENTITY}\n")
    print(f"Orders with payments in Olist : {total:,}")
    print(f"  removed (missing)           : {n_missing:,}")
    print(f"  amount changed (mismatch)   : {n_mismatch:,}")
    print(f"  written twice (duplicate)   : {n_duplicate:,}")
    print(f"Order records written         : {len(final_records):,}")
    print(f"  in history file             : {len(history):,}")
    print(f"  in {daily_files} daily files          : {daily_orders:,}")
    assert len(history) + daily_orders == len(final_records)
    print(f"\nAnswer key saved: {ANSWER_KEYS / 'settlement_injected_issues.csv'}")
    print("Done.")


if __name__ == "__main__":
    main()
