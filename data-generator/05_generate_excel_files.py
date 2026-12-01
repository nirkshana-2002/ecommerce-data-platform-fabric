"""Generate the two Excel sources that business users maintain by hand.

1. marketing_spend: monthly spend per channel.
2. seller_onboarding: when and how each seller joined.

Like real spreadsheets, each sheet has a title in row 1 and the column headers in
row 3, so the loader later has to handle that.

Delivery pattern:
- everything up to the history date goes into one history workbook
- later months arrive as one workbook per month, delivered on the 1st of the next month
"""
import numpy as np
import pandas as pd

from common import (
    CUTOFF,
    LANDING_OUT,
    SEED,
    clear_entity,
    day_by_order,
    landing_folder,
    read_raw,
    to_day,
)

SOURCE_SYSTEM = "marketing_excel"
CHANNEL_SHARE = {"Google Ads": 0.35, "Meta Ads": 0.30, "Affiliates": 0.15, "Influencers": 0.15, "Email": 0.05}
COST_PER_ORDER_BRL = 12.0
FIRST_MONTH = "2016-09"
LAST_MONTH = "2018-09"
ACCOUNT_MANAGERS = [f"AM-{n:02d}" for n in range(1, 9)]
TIERS = {"Gold": 8.0, "Silver": 10.0, "Bronze": 12.0}


def write_sheet(df: pd.DataFrame, folder, file_name: str, sheet: str, title: str) -> None:
    with pd.ExcelWriter(folder / file_name, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name=sheet, index=False, startrow=2)
        writer.sheets[sheet]["A1"] = title


def next_month_start(day: pd.Timestamp) -> pd.Timestamp:
    return day.to_period("M").to_timestamp() + pd.offsets.MonthBegin(1)


def marketing_spend(orders: pd.DataFrame, rng: np.random.Generator) -> None:
    clear_entity(SOURCE_SYSTEM, "marketing_spend")
    orders_per_month = to_day(orders["order_purchase_timestamp"]).dt.to_period("M").value_counts()

    rows = []
    for month in pd.period_range(FIRST_MONTH, LAST_MONTH, freq="M"):
        total = orders_per_month.get(month, 0) * COST_PER_ORDER_BRL * rng.uniform(0.9, 1.1)
        for channel, share in CHANNEL_SHARE.items():
            spend = round(total * share * rng.uniform(0.9, 1.1), 2)
            impressions = int(spend * rng.uniform(80, 150))
            clicks = int(impressions * rng.uniform(0.01, 0.04))
            rows.append((month.to_timestamp().date(), channel, spend, impressions, clicks))
    data = pd.DataFrame(rows, columns=["month", "channel", "spend_brl", "impressions", "clicks"])
    data["month_start"] = pd.to_datetime(data["month"])

    history = data[data["month_start"] <= CUTOFF].drop(columns="month_start")
    folder = landing_folder(SOURCE_SYSTEM, "marketing_spend", CUTOFF)
    write_sheet(history, folder, f"marketing_spend_history_{CUTOFF:%Y%m%d}.xlsx", "Spend",
                "Meridian Retail - Marketing spend report (history)")

    monthly_files = 0
    for month_start, group in data[data["month_start"] > CUTOFF].groupby("month_start"):
        delivered = next_month_start(month_start)
        folder = landing_folder(SOURCE_SYSTEM, "marketing_spend", delivered)
        write_sheet(group.drop(columns="month_start"), folder,
                    f"marketing_spend_{month_start:%Y%m}.xlsx", "Spend",
                    f"Meridian Retail - Marketing spend report {month_start:%Y-%m}")
        monthly_files += 1

    print(f"marketing_spend   : {len(data)} rows ({len(history)} in history, "
          f"{len(data) - len(history)} in {monthly_files} monthly files)")


def seller_onboarding(orders: pd.DataFrame, rng: np.random.Generator) -> None:
    clear_entity(SOURCE_SYSTEM, "seller_onboarding")
    sellers = read_raw("olist_sellers_dataset.csv")
    items = read_raw("olist_order_items_dataset.csv")

    items_day = items["order_id"].map(day_by_order(orders))
    first_order = items_day.groupby(items["seller_id"]).min()
    n = len(sellers)

    fallback = pd.Series(CUTOFF - pd.to_timedelta(rng.integers(1, 400, n), unit="D"), index=sellers.index)
    first = sellers["seller_id"].map(first_order).fillna(fallback)
    onboarding = first - pd.to_timedelta(rng.integers(7, 181, n), unit="D")

    tier = np.array(list(TIERS))[rng.choice(len(TIERS), n, p=[0.15, 0.35, 0.50])]
    data = pd.DataFrame(
        {
            "seller_id": sellers["seller_id"],
            "seller_state": sellers["seller_state"],
            "onboarding_date": onboarding.dt.date,
            "account_manager": np.array(ACCOUNT_MANAGERS)[rng.integers(0, len(ACCOUNT_MANAGERS), n)],
            "tier": tier,
            "commission_pct": [TIERS[t] for t in tier],
            "contract_type": np.where(rng.random(n) < 0.2, "Premium", "Standard"),
        }
    )
    data["onboarding_ts"] = onboarding.values

    history = data[data["onboarding_ts"] <= CUTOFF].drop(columns="onboarding_ts")
    folder = landing_folder(SOURCE_SYSTEM, "seller_onboarding", CUTOFF)
    write_sheet(history, folder, f"seller_onboarding_history_{CUTOFF:%Y%m%d}.xlsx", "Sellers",
                "Meridian Retail - Seller onboarding (history)")

    later = data[data["onboarding_ts"] > CUTOFF].copy()
    later["delivered"] = later["onboarding_ts"].map(next_month_start)
    monthly_files = 0
    for delivered, group in later.groupby("delivered"):
        folder = landing_folder(SOURCE_SYSTEM, "seller_onboarding", delivered)
        write_sheet(group.drop(columns=["onboarding_ts", "delivered"]), folder,
                    f"seller_onboarding_{delivered:%Y%m%d}.xlsx", "Sellers",
                    f"Meridian Retail - Seller onboarding {delivered:%Y-%m}")
        monthly_files += 1

    assert len(history) + len(later) == n
    print(f"seller_onboarding : {n:,} rows ({len(history):,} in history, "
          f"{len(later):,} in {monthly_files} monthly files)")


def main() -> None:
    rng = np.random.default_rng(SEED)
    orders = read_raw("olist_orders_dataset.csv")
    print(f"Output folder: {LANDING_OUT / SOURCE_SYSTEM}\n")
    marketing_spend(orders, rng)
    seller_onboarding(orders, rng)
    print("\nDone.")


if __name__ == "__main__":
    main()
