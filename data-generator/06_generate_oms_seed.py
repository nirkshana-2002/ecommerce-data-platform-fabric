"""Generate the data for the Order Management System (OMS) database.

The OMS holds the master data: customers, products and sellers. To simulate a system
that changes over time, the data is split in two:

1. INITIAL files: the state of the database on the history date (30 Jun 2018).
2. CHANGE files: what happens after that date (new customers, address changes,
   product category corrections). A later step applies these changes day by day,
   so the pipeline can pick them up with an updated_at watermark.

Customers get synthetic names, e-mails and phone numbers (clearly fake), so the project
can show PII masking later. The list of address changes is saved as an "answer key",
so you can verify the SCD Type 2 history in Silver.
"""
import re
import unicodedata

import numpy as np
import pandas as pd
from faker import Faker

from common import ANSWER_KEYS, CUTOFF, ROOT, SEED, read_raw

OUT_DIR = ROOT / "local_data" / "generated" / "oms_seed"
WINDOW_START = pd.Timestamp("2018-07-01 00:00:00")
WINDOW_END = pd.Timestamp("2018-10-17 23:59:59")
ADDRESS_CHANGE_RATE = 0.05
PRODUCT_CHANGE_RATE = 0.01
INITIAL_PRODUCT_TS = "2018-06-30 00:00:00"


def slug(text: str) -> str:
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", ".", text.lower()).strip(".")


def build_customers(rng: np.random.Generator) -> pd.DataFrame:
    customers = read_raw("olist_customers_dataset.csv")
    orders = read_raw("olist_orders_dataset.csv")[["order_id", "customer_id", "order_purchase_timestamp"]]

    merged = customers.merge(orders, on="customer_id")
    merged["purchase_ts"] = pd.to_datetime(merged["order_purchase_timestamp"])
    merged = merged.sort_values(["customer_unique_id", "purchase_ts"])
    first = merged.drop_duplicates("customer_unique_id", keep="first").reset_index(drop=True)

    result = pd.DataFrame(
        {
            "customer_unique_id": first["customer_unique_id"],
            "zip_code_prefix": first["customer_zip_code_prefix"],
            "city": first["customer_city"],
            "state": first["customer_state"],
            "created_at": first["purchase_ts"].dt.floor("s"),
        }
    )

    fake = Faker("pt_BR")
    Faker.seed(SEED)
    names = [fake.name() for _ in range(len(result))]
    suffix = rng.integers(1000, 9999, len(result))
    result["full_name"] = names
    result["email"] = [f"{slug(n)}.{s}@example.com" for n, s in zip(names, suffix)]
    ddd = rng.integers(11, 99, len(result))
    number = rng.integers(10_000_000, 99_999_999, len(result))
    result["phone"] = [f"+55 {d} 9{n}" for d, n in zip(ddd, number)]
    return result[["customer_unique_id", "full_name", "email", "phone",
                   "zip_code_prefix", "city", "state", "created_at"]]


def customer_files(customers: pd.DataFrame, rng: np.random.Generator):
    initial = customers[customers["created_at"] <= CUTOFF + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)].copy()
    initial["updated_at"] = initial["created_at"]
    later = customers[~customers["customer_unique_id"].isin(initial["customer_unique_id"])]

    new_rows = later.assign(change_ts=later["created_at"], change_type="NEW_CUSTOMER")

    candidates = customers[customers["created_at"] < pd.Timestamp("2018-10-01")]
    n_changes = int(len(customers) * ADDRESS_CHANGE_RATE)
    chosen = candidates.sample(n=n_changes, random_state=SEED).reset_index(drop=True)

    start = np.maximum(chosen["created_at"] + pd.Timedelta(days=1), WINDOW_START)
    span_seconds = ((WINDOW_END - start).dt.total_seconds()).astype(int)
    offsets = (rng.random(n_changes) * span_seconds).astype(int)
    change_ts = start + pd.to_timedelta(offsets, unit="s")

    pool = customers[["zip_code_prefix", "city", "state"]].reset_index(drop=True)
    pick = rng.integers(0, len(pool), n_changes)
    new_addr = pool.iloc[pick].reset_index(drop=True)
    same = (new_addr["zip_code_prefix"] == chosen["zip_code_prefix"]) & (new_addr["city"] == chosen["city"])
    while same.any():
        pick[same.values] = rng.integers(0, len(pool), int(same.sum()))
        new_addr = pool.iloc[pick].reset_index(drop=True)
        same = (new_addr["zip_code_prefix"] == chosen["zip_code_prefix"]) & (new_addr["city"] == chosen["city"])

    address_changes = chosen[["customer_unique_id", "full_name", "email", "phone"]].copy()
    address_changes["zip_code_prefix"] = new_addr["zip_code_prefix"]
    address_changes["city"] = new_addr["city"]
    address_changes["state"] = new_addr["state"]
    address_changes["change_ts"] = change_ts.dt.floor("s")
    address_changes["change_type"] = "ADDRESS_CHANGE"

    answer = pd.DataFrame(
        {
            "customer_unique_id": chosen["customer_unique_id"],
            "change_ts": address_changes["change_ts"],
            "old_zip": chosen["zip_code_prefix"], "old_city": chosen["city"], "old_state": chosen["state"],
            "new_zip": new_addr["zip_code_prefix"], "new_city": new_addr["city"], "new_state": new_addr["state"],
        }
    ).sort_values("change_ts")

    columns = ["change_ts", "change_type", "customer_unique_id", "full_name", "email", "phone",
               "zip_code_prefix", "city", "state"]
    changes = pd.concat([new_rows[columns], address_changes[columns]]).sort_values(["change_ts", "customer_unique_id"])
    changes.insert(0, "change_id", range(1, len(changes) + 1))
    return initial, changes.reset_index(drop=True), answer


def product_files(rng: np.random.Generator):
    products = read_raw("olist_products_dataset.csv")
    initial = pd.DataFrame(
        {
            "product_id": products["product_id"],
            "category_name_pt": products["product_category_name"],
            "name_length": products["product_name_lenght"],
            "description_length": products["product_description_lenght"],
            "photos_qty": products["product_photos_qty"],
            "weight_g": products["product_weight_g"],
            "length_cm": products["product_length_cm"],
            "height_cm": products["product_height_cm"],
            "width_cm": products["product_width_cm"],
            "updated_at": INITIAL_PRODUCT_TS,
        }
    )

    n_changes = int(len(initial) * PRODUCT_CHANGE_RATE)
    chosen = initial.sample(n=n_changes, random_state=SEED).reset_index(drop=True)
    categories = np.array(sorted(c for c in initial["category_name_pt"].unique() if c))
    new_cat = categories[rng.integers(0, len(categories), n_changes)]
    same = new_cat == chosen["category_name_pt"].values
    while same.any():
        new_cat[same] = categories[rng.integers(0, len(categories), int(same.sum()))]
        same = new_cat == chosen["category_name_pt"].values

    span = int((WINDOW_END - WINDOW_START).total_seconds())
    change_ts = WINDOW_START + pd.to_timedelta((rng.random(n_changes) * span).astype(int), unit="s")
    changes = pd.DataFrame(
        {"change_ts": change_ts, "product_id": chosen["product_id"], "new_category_name_pt": new_cat}
    ).sort_values("change_ts").reset_index(drop=True)
    changes.insert(0, "change_id", range(1, len(changes) + 1))

    answer = changes.merge(
        chosen[["product_id", "category_name_pt"]].rename(columns={"category_name_pt": "old_category_name_pt"}),
        on="product_id",
    )
    return initial, changes, answer


def seller_file() -> pd.DataFrame:
    sellers = read_raw("olist_sellers_dataset.csv")
    return pd.DataFrame(
        {
            "seller_id": sellers["seller_id"],
            "zip_code_prefix": sellers["seller_zip_code_prefix"],
            "city": sellers["seller_city"],
            "state": sellers["seller_state"],
            "updated_at": INITIAL_PRODUCT_TS,
        }
    )


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    ANSWER_KEYS.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(SEED)

    customers = build_customers(rng)
    cust_initial, cust_changes, cust_answer = customer_files(customers, rng)
    prod_initial, prod_changes, prod_answer = product_files(rng)
    sellers = seller_file()

    def save(df: pd.DataFrame, name: str, folder=OUT_DIR) -> None:
        df.to_csv(folder / name, index=False, date_format="%Y-%m-%d %H:%M:%S", encoding="utf-8")

    save(cust_initial, "customers_initial.csv")
    save(cust_changes, "customer_changes.csv")
    save(prod_initial, "products_initial.csv")
    save(prod_changes, "product_changes.csv")
    save(sellers, "sellers.csv")
    save(cust_answer, "customer_address_changes.csv", ANSWER_KEYS)
    save(prod_answer, "product_category_changes.csv", ANSWER_KEYS)

    new_customers = int((cust_changes["change_type"] == "NEW_CUSTOMER").sum())
    address_changes = int((cust_changes["change_type"] == "ADDRESS_CHANGE").sum())
    print(f"Output folder: {OUT_DIR}\n")
    print(f"customers (all)            : {len(customers):,}")
    print(f"  initial (before 1 Jul)   : {len(cust_initial):,}")
    print(f"  new customers later      : {new_customers:,}")
    print(f"  address changes later    : {address_changes:,}")
    print(f"products initial           : {len(prod_initial):,}")
    print(f"  category corrections     : {len(prod_changes):,}")
    print(f"sellers                    : {len(sellers):,}")
    assert len(cust_initial) + new_customers == len(customers)
    print("\nAnswer keys saved in:", ANSWER_KEYS)
    print("Done.")


if __name__ == "__main__":
    main()
