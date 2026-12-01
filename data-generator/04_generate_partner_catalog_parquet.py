"""Generate the partner product catalog as weekly full-refresh Parquet snapshots.

A partner sends the complete catalog every Monday. Between snapshots a few products
change price or are switched on and off. The changes are saved as an "answer key",
so you can verify later that your pipeline detected them.

Output: one baseline snapshot on the history date, then one file per week.
"""
import numpy as np
import pandas as pd

from common import (
    ANSWER_KEYS,
    CUTOFF,
    LANDING_OUT,
    SEED,
    clear_entity,
    landing_folder,
    read_raw,
)

SOURCE_SYSTEM = "partner_catalog"
ENTITY = "catalog"
LAST_SNAPSHOT = pd.Timestamp("2018-10-15")
PRICE_CHANGE_RATE = 0.008
ACTIVE_FLIP_RATE = 0.003
BRANDS = [
    "Aurora", "Brasa", "Cobalto", "Delta Home", "Estrela", "Fenix", "Gaia", "Horizonte",
    "Iris", "Jade", "Kappa", "Luma", "Meridiano", "Nova", "Onda", "Pampa",
    "Quartzo", "Rio Verde", "Sol", "Tupa",
]


def build_baseline(rng: np.random.Generator) -> pd.DataFrame:
    products = read_raw("olist_products_dataset.csv")
    translation = read_raw("product_category_name_translation.csv")
    items = read_raw("olist_order_items_dataset.csv")

    english = dict(zip(translation["product_category_name"], translation["product_category_name_english"]))
    mean_price = items["price"].astype(float).groupby(items["product_id"]).mean()

    def number(column: str) -> pd.Series:
        return pd.to_numeric(products[column], errors="coerce")

    n = len(products)
    price = products["product_id"].map(mean_price)
    price = price * rng.uniform(1.0, 1.2, n)
    price = price.fillna(pd.Series(rng.lognormal(4.2, 0.7, n), index=products.index))

    category_pt = products["product_category_name"].replace("", "unknown")
    return pd.DataFrame(
        {
            "product_id": products["product_id"],
            "sku": "SKU-" + products["product_id"].str[:8].str.upper(),
            "brand": np.array(BRANDS)[rng.integers(0, len(BRANDS), n)],
            "category_pt": category_pt,
            "category_en": category_pt.map(english).fillna("unknown"),
            "weight_g": number("product_weight_g"),
            "length_cm": number("product_length_cm"),
            "height_cm": number("product_height_cm"),
            "width_cm": number("product_width_cm"),
            "list_price": price.round(2),
            "is_active": True,
        }
    )


def main() -> None:
    clear_entity(SOURCE_SYSTEM, ENTITY)
    ANSWER_KEYS.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(SEED)

    snapshot = build_baseline(rng)
    snapshot_dates = [CUTOFF] + list(pd.date_range("2018-07-02", LAST_SNAPSHOT, freq="7D"))

    changes = []
    rows_per_file = len(snapshot)
    for number, snap_date in enumerate(snapshot_dates):
        if number > 0:
            snapshot = snapshot.copy()
            n = len(snapshot)

            price_idx = rng.choice(n, size=int(n * PRICE_CHANGE_RATE), replace=False)
            for i in price_idx:
                old = snapshot.iloc[i, snapshot.columns.get_loc("list_price")]
                new = round(float(old) * rng.uniform(0.85, 1.15), 2)
                snapshot.iloc[i, snapshot.columns.get_loc("list_price")] = new
                changes.append((snap_date.date(), snapshot.iloc[i]["product_id"], "price_change", old, new))

            flip_idx = rng.choice(n, size=int(n * ACTIVE_FLIP_RATE), replace=False)
            for i in flip_idx:
                col = snapshot.columns.get_loc("is_active")
                old = bool(snapshot.iloc[i, col])
                snapshot.iloc[i, col] = not old
                changes.append((snap_date.date(), snapshot.iloc[i]["product_id"], "active_flag_change", old, not old))

        output = snapshot.copy()
        output["snapshot_date"] = snap_date.date()
        folder = landing_folder(SOURCE_SYSTEM, ENTITY, snap_date)
        output.to_parquet(folder / f"catalog_{snap_date:%Y%m%d}.parquet", index=False)

    key = pd.DataFrame(
        changes, columns=["snapshot_date", "product_id", "change_type", "old_value", "new_value"]
    ).astype({"old_value": str, "new_value": str})
    key.to_csv(ANSWER_KEYS / "catalog_changes.csv", index=False)

    print(f"Output folder: {LANDING_OUT / SOURCE_SYSTEM / ENTITY}\n")
    print(f"Snapshots written : {len(snapshot_dates)} (first {snapshot_dates[0]:%Y-%m-%d}, last {snapshot_dates[-1]:%Y-%m-%d})")
    print(f"Rows per snapshot : {rows_per_file:,}")
    print(f"Changes injected  : {len(changes):,}")
    print(f"\nAnswer key saved: {ANSWER_KEYS / 'catalog_changes.csv'}")
    print("Done.")


if __name__ == "__main__":
    main()
