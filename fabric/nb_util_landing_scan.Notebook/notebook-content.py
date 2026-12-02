# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "7245e68b-6704-4e47-9eb9-1a7ddf10058b",
# META       "default_lakehouse_name": "lh_control",
# META       "default_lakehouse_workspace_id": "ac06e1f5-623a-4da8-a5db-dc1386e6f999",
# META       "known_lakehouses": [
# META         {
# META           "id": "7245e68b-6704-4e47-9eb9-1a7ddf10058b"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Paste the ABFS path of the landing folder 

LANDING_ROOT = "abfss://ac06e1f5-623a-4da8-a5db-dc1386e6f999@onelake.dfs.fabric.microsoft.com/67e7c6b9-8560-4146-bffc-8e8273a7112f/Files/landing"
LOG_TABLE = "dbo.ctl_landing_log"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# creating log table

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {LOG_TABLE} (
    file_path  STRING,
    file_name  STRING,
    source_system  STRING,
    entity   STRING,
    ingest_date DATE,
    file_size_bytes BIGINT,
    status  STRING,
    landed_ts TIMESTAMP,
    processed_ts TIMESTAMP
) USING DELTA
""")
print("Log table is ready:", LOG_TABLE)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# scanning the landing folder

from datetime import datetime


def list_files(path):

    """Walk through all sub-folders and return every file."""

    for item in notebookutils.fs.ls(path):
        if item.isDir:
            yield from list_files(item.path)
        else:
            yield item


rows = []
skipped = 0

for f in list_files(LANDING_ROOT):
    rel = f.path.split("/landing/", 1)[1]
    parts = rel.split("/") 
    if len(parts) < 4 or not parts[2].startswith("ingest_date="):
        skipped += 1
        print("Skipped:", rel)
        continue
    ingest_date = datetime.strptime(parts[2].replace("ingest_date=", ""), "%Y-%m-%d").date()
    rows.append((rel, f.name, parts[0], parts[1], ingest_date, int(f.size)))

print(f"Files found: {len(rows)}   Skipped (not matching the folder pattern): {skipped}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Adding only new files to log

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DateType, LongType

schema = StructType([
    StructField("file_path", StringType()),
    StructField("file_name", StringType()),
    StructField("source_system", StringType()),
    StructField("entity", StringType()),
    StructField("ingest_date", DateType()),
    StructField("file_size_bytes", LongType()),
])

found = spark.createDataFrame(rows, schema)
already_logged = spark.table(LOG_TABLE).select("file_path")

new_files = (
    found.join(already_logged, "file_path", "left_anti")
    .withColumn("status", F.lit("landed"))
    .withColumn("landed_ts", F.current_timestamp())
    .withColumn("processed_ts", F.lit(None).cast("timestamp"))
    .select("file_path", "file_name", "source_system", "entity", "ingest_date",
            "file_size_bytes", "status", "landed_ts", "processed_ts")
)

new_count = new_files.count()
if new_count > 0:
    new_files.write.mode("append").insertInto(LOG_TABLE)
print(f"New files added to the log: {new_count}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# checking the result

spark.sql(f"""
SELECT source_system, entity, status, COUNT(*) AS files
FROM {LOG_TABLE}
GROUP BY source_system, entity, status
ORDER BY source_system, entity
""").show(truncate=False)

print("Total row counts in log:", spark.table(LOG_TABLE).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
