"""Shared settings and helpers for the data generator scripts."""
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "local_data" / "olist_raw"
LANDING_OUT = ROOT / "local_data" / "generated" / "landing"
ANSWER_KEYS = ROOT / "local_data" / "generated" / "answer_keys"

CUTOFF = pd.Timestamp("2018-06-30")  # history up to and including this day, daily files after it
SEED = 42  # fixed seed, so every run creates the same data


def read_raw(file_name: str) -> pd.DataFrame:
    """Read an Olist CSV with every column as text, exactly as delivered."""
    return pd.read_csv(RAW_DIR / file_name, dtype=str, keep_default_na=False)


def to_day(series: pd.Series) -> pd.Series:
    """Convert a text timestamp column to a date (time set to midnight)."""
    return pd.to_datetime(series).dt.normalize()


def day_by_order(orders: pd.DataFrame) -> pd.Series:
    """Map order_id to the day the order was placed."""
    days = to_day(orders["order_purchase_timestamp"])
    return pd.Series(days.values, index=orders["order_id"])


def landing_folder(source_system: str, entity: str, ingest_date: pd.Timestamp) -> Path:
    """Return (and create) the landing folder for one source, entity and day."""
    folder = LANDING_OUT / source_system / entity / f"ingest_date={ingest_date:%Y-%m-%d}"
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def clear_entity(source_system: str, entity: str) -> None:
    """Delete previously generated files of one entity, so a re-run starts clean."""
    import shutil

    folder = LANDING_OUT / source_system / entity
    if folder.exists():
        shutil.rmtree(folder)
