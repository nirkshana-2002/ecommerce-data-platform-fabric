"""Place the one-time Olist reference files into the landing folder structure.

These files do not change daily, so each one is delivered once, on the history date.
"""
import shutil

from common import CUTOFF, LANDING_OUT, RAW_DIR, clear_entity, landing_folder

SOURCE_SYSTEM = "olist_files"

FILES = {
    "geolocation": "olist_geolocation_dataset.csv",
    "product_category_translation": "product_category_name_translation.csv",
}


def main() -> None:
    print(f"Output folder: {LANDING_OUT / SOURCE_SYSTEM}\n")
    for entity, file_name in FILES.items():
        clear_entity(SOURCE_SYSTEM, entity)
        target_folder = landing_folder(SOURCE_SYSTEM, entity, CUTOFF)
        shutil.copy2(RAW_DIR / file_name, target_folder / file_name)
        size_mb = (target_folder / file_name).stat().st_size / (1024 * 1024)
        print(f"{entity:<30} -> {target_folder.name}/{file_name}  ({size_mb:.1f} MB)")
    print("\nDone.")


if __name__ == "__main__":
    main()
