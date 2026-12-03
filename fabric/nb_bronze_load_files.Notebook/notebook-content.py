# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "77247fcd-31e4-4da2-8798-ba91a94b5da4",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "ac06e1f5-623a-4da8-a5db-dc1386e6f999",
# META       "known_lakehouses": [
# META         {
# META           "id": "77247fcd-31e4-4da2-8798-ba91a94b5da4"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************


LANDING_ROOT = "abfss://ac06e1f5-623a-4da8-a5db-dc1386e6f999@onelake.dfs.fabric.microsoft.com/67e7c6b9-8560-4146-bffc-8e8273a7112f/Files/landing"
CTL_LOG_PATH = "abfss://ac06e1f5-623a-4da8-a5db-dc1386e6f999@onelake.dfs.fabric.microsoft.com/7245e68b-6704-4e47-9eb9-1a7ddf10058b/Tables/dbo/ctl_landing_log"
ONLY_ENTITIES = ["customer_reference"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


import json
from datetime import datetime, timezone
import uuid



import pandas as pd
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType)

LANDING_ROOT = LANDING_ROOT.rstrip("/")
CTL_LOG_PATH = CTL_LOG_PATH.rstrip("/")
CTL_ROOT = CTL_LOG_PATH.rsplit("/", 1)[0]
CONFIG_PATH = f"{CTL_ROOT}/ctl_source_config"
AUDIT_PATH = f"{CTL_ROOT}/audit_pipeline_runs"
BATCH_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
NOTEBOOK = "nb_bronze_load_files"
print("Batch id:", BATCH_ID)


def table_exists(name):
    try:
        spark.table(name)
        return True
    except Exception:
        return False


def read_files(fmt, paths, options):
    """Read the landed files of one entity. Returns a DataFrame with a _file_url column."""
    if fmt == "csv":
        df = (spark.read.option("header", "true").option("multiLine", "true")
              .option("escape", '"').csv(paths))
        return df.withColumn("_file_url", F.input_file_name())
    if fmt == "json":
        df = (spark.read.option("multiLine", "true").json(paths)
              .withColumn("_file_url", F.input_file_name()))
        array_column = options.get("explode")
        if array_column:
            top = [c for c in df.columns if c != array_column]
            df = df.select(*top, F.explode(array_column).alias("_rec")).select(*top, "_rec.*")
        return df
    if fmt == "parquet":
        return spark.read.parquet(*paths).withColumn("_file_url", F.input_file_name())
    if fmt == "json_raw":
        df = spark.read.option("wholetext", "true").text(paths).withColumnRenamed("value", "raw_json")
        return df.withColumn("_file_url", F.input_file_name())
    if fmt == "excel":
        frames = []
        for i, path in enumerate(paths):
            local = f"/tmp/bronze_excel_{i}.xlsx"
            notebookutils.fs.cp(path, f"file:{local}", True)
            pdf = pd.read_excel(local, sheet_name=options["sheet"],
                                skiprows=options.get("skiprows", 0), dtype=str)
            pdf["_file_url"] = path
            frames.append(pdf)
        pdf = pd.concat(frames, ignore_index=True).astype(object)
        pdf = pdf.where(pdf.notna(), None)
        schema = StructType([StructField(str(c), StringType()) for c in pdf.columns])
        return spark.createDataFrame(pdf.values.tolist(), schema)
    raise ValueError(f"Unsupported format: {fmt}")


def add_metadata(df, source_system):
    rel = F.regexp_extract("_file_url", r"/landing/(.*)$", 1)
    return (df
            .withColumn("_source_system", F.lit(source_system))
            .withColumn("_source_file", rel)
            .withColumn("_ingest_date", F.to_date(F.regexp_extract(rel, r"ingest_date=([0-9\-]+)", 1)))
            .withColumn("_load_type", F.when(rel.contains("_history_"), "history").otherwise("incremental"))
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_batch_id", F.lit(BATCH_ID))
            .drop("_file_url"))


audit_schema = StructType([
    StructField("run_id", StringType()), StructField("notebook", StringType()),
    StructField("source_system", StringType()), StructField("entity", StringType()),
    StructField("target_table", StringType()), StructField("files_processed", IntegerType()),
    StructField("rows_loaded", LongType()), StructField("status", StringType()),
    StructField("message", StringType()), StructField("start_ts", TimestampType()),
    StructField("end_ts", TimestampType()),
])


def write_audit(src, ent, target, n_files, n_rows, status, message, started):
    row = [(BATCH_ID, NOTEBOOK, src, ent, target, n_files, n_rows, status,
            message, started, datetime.now(timezone.utc))]
    spark.createDataFrame(row, audit_schema).write.format("delta").mode("append").save(AUDIT_PATH)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

config = spark.read.format("delta").load(CONFIG_PATH).filter("enabled = true").collect()
if ONLY_ENTITIES:
    config = [c for c in config if c.entity in ONLY_ENTITIES]

log_table = DeltaTable.forPath(spark, CTL_LOG_PATH)

for cfg in config:
    started = datetime.now(timezone.utc)
    src, ent = cfg.source_system, cfg.entity
    target = f"dbo.{cfg.target_table}"
    options = json.loads(cfg.options) if cfg.options else {}
    try:
        files = [r.file_path for r in (
            spark.read.format("delta").load(CTL_LOG_PATH)
            .filter((F.col("source_system") == src) & (F.col("entity") == ent) & (F.col("status") == "landed"))
            .select("file_path").collect())]

        if not files:
            print(f"{src}/{ent}: no new files")
            write_audit(src, ent, target, 0, 0, "skipped", "no new files", started)
            continue

        paths = [f"{LANDING_ROOT}/{f}" for f in files]
        df = add_metadata(read_files(cfg.file_format, paths, options), src)

        if table_exists(target):   # re-run safety: remove rows of these files first
            in_list = ", ".join("'" + f + "'" for f in files)
            spark.sql(f"DELETE FROM {target} WHERE _source_file IN ({in_list})")

        df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(target)

        rows = spark.sql(f"SELECT COUNT(*) AS n FROM {target} WHERE _batch_id = '{BATCH_ID}'").collect()[0]["n"]

        log_table.update(
            condition=F.col("file_path").isin(files) & (F.col("status") == "landed"),
            set={"status": F.lit("processed"), "processed_ts": F.current_timestamp()},
        )
        write_audit(src, ent, target, len(files), rows, "success", "", started)
        print(f"OK   {src}/{ent}: {len(files)} files, {rows:,} rows -> {target}")

    except Exception as e:
        write_audit(src, ent, target, 0, 0, "failed", str(e)[:500], started)
        print(f"FAILED {src}/{ent}: {str(e)[:300]}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

expected = {
    "brz_orders": 101429, "brz_order_items": 114902, "brz_payments": 105962,
    "brz_reviews": 99224, "brz_geolocation": 1000163, "brz_category_translation": 71,
    "brz_settlement": 99340, "brz_catalog": 560167,
    "brz_marketing_spend": 125, "brz_seller_onboarding": 3095,
    "brz_ref_geography": 27, "brz_fx_rates": 110,
    "brz_customers": 100875, "brz_products": 33280, "brz_sellers": 3095,
}
for table, exp in expected.items():
    if table_exists(f"dbo.{table}"):
        n = spark.table(f"dbo.{table}").count()
        print(f"{'OK   ' if n == exp else 'CHECK'} {table}: {n:,} (expected {exp:,})")
    else:
        print(f"      {table}: not loaded yet")

spark.read.format("delta").load(CTL_LOG_PATH).groupBy("status").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for table, exp in {"brz_ref_geography": 27, "brz_fx_rates": 110}.items():
    n = spark.table(f"dbo.{table}").count()
    print(f"{'OK   ' if n == exp else 'CHECK'} {table}: {n:,} (expected {exp:,})")

# Is the history file daily or weekly?
import json
hist = spark.table("dbo.brz_fx_rates").filter("_load_type = 'history'").collect()[0]["raw_json"]
rates = json.loads(hist)["rates"]
print(f"History file: {len(rates)} dates, first {min(rates)}, last {max(rates)}")

spark.read.format("delta").load(CTL_LOG_PATH).groupBy("status").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for table in ["brz_customers", "brz_products", "brz_sellers"]:
    print(table, f"{spark.table('dbo.' + table).count():,}")
spark.sql("""
    SELECT _load_type, COUNT(*) AS rows
    FROM dbo.brz_customers GROUP BY _load_type
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for table, exp in {"brz_orders": 101429, "brz_order_items": 114902, "brz_payments": 105962}.items():
    n = spark.table(f"dbo.{table}").count()
    print(f"{'OK   ' if n == exp else 'CHECK'} {table}: {n:,} (expected {exp:,})")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
