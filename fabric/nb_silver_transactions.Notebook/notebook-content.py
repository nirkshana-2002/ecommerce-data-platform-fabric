# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ec61679a-4346-4028-88f0-2851e1b53512",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "ac06e1f5-623a-4da8-a5db-dc1386e6f999",
# META       "known_lakehouses": [
# META         {
# META           "id": "ec61679a-4346-4028-88f0-2851e1b53512"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

BRONZE_TABLE_PATH = "abfss://ac06e1f5-623a-4da8-a5db-dc1386e6f999@onelake.dfs.fabric.microsoft.com/77247fcd-31e4-4da2-8798-ba91a94b5da4/Tables/dbo/brz_orders"
CONTROL_TABLE_PATH = "abfss://ac06e1f5-623a-4da8-a5db-dc1386e6f999@onelake.dfs.fabric.microsoft.com/7245e68b-6704-4e47-9eb9-1a7ddf10058b/Tables/dbo/ctl_landing_log"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F

BRONZE_ROOT = BRONZE_TABLE_PATH.rstrip("/").rsplit("/", 1)[0]
CTL_ROOT = CONTROL_TABLE_PATH.rstrip("/").rsplit("/", 1)[0]
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
META = ["_source_system", "_source_file", "_ingest_date", "_load_type", "_ingest_ts", "_batch_id"]


def bronze(name):
    return spark.read.format("delta").load(f"{BRONZE_ROOT}/{name}")


print("Run id:", RUN_ID)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_util_dq_engine

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def tsc(col, alias):
    return F.expr(f"try_cast({col} as timestamp)").alias(alias)


orders = bronze("brz_orders").select(
    "order_id", "customer_id", "order_status",
    tsc("order_purchase_timestamp", "order_purchase_ts"),
    tsc("order_approved_at", "order_approved_ts"),
    tsc("order_delivered_carrier_date", "order_delivered_carrier_ts"),
    tsc("order_delivered_customer_date", "order_delivered_customer_ts"),
    tsc("order_estimated_delivery_date", "order_estimated_delivery_ts"),
    *META)

items = bronze("brz_order_items").select(
    "order_id",
    F.expr("try_cast(order_item_id as int)").alias("order_item_id"),
    "product_id", "seller_id",
    tsc("shipping_limit_date", "shipping_limit_ts"),
    F.expr("try_cast(price as decimal(12,2))").alias("price"),
    F.expr("try_cast(freight_value as decimal(12,2))").alias("freight_value"),
    *META)

payments = bronze("brz_payments").select(
    "order_id",
    F.expr("try_cast(payment_sequential as int)").alias("payment_sequential"),
    "payment_type",
    F.expr("try_cast(payment_installments as int)").alias("payment_installments"),
    F.expr("try_cast(payment_value as decimal(12,2))").alias("payment_value"),
    *META)

jobs = [
    # rule entity, typed data, business key, Silver table
    ("orders", orders, ["order_id"], "slv_orders"),
    ("order_items", items, ["order_id", "order_item_id"], "slv_order_items"),
    ("order_payments", payments, ["order_id", "payment_sequential"], "slv_payments"),
]

for entity, typed, keys, target in jobs:
    bronze_rows = typed.count()
    clean, rejected = run_quality_checks(typed, entity, keys, RUN_ID)   # 1. validate
    silver = dedupe_latest(clean, keys).withColumn("_silver_ts", F.current_timestamp())   # 2. deduplicate
    (silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(f"dbo.{target}"))
    silver_rows = spark.table(f"dbo.{target}").count()
    duplicates = bronze_rows - rejected - silver_rows
    print(f"{entity}: bronze {bronze_rows:,} | rejected {rejected:,} | duplicates removed {duplicates:,} | silver {silver_rows:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
    SELECT entity, failed_rules, COUNT(*) AS rows
    FROM dbo.dq_quarantine GROUP BY entity, failed_rules ORDER BY entity, failed_rules
""").show(truncate=False)

spark.sql("""
    SELECT entity, rule_name, severity, rows_checked, rows_failed
    FROM dbo.dq_results WHERE run_id = '%s' ORDER BY entity, rule_name
""" % RUN_ID).show(truncate=False)

spark.sql("""
    SELECT COUNT(*) AS orphan_items FROM dbo.slv_order_items i
    LEFT ANTI JOIN dbo.slv_orders o ON i.order_id = o.order_id
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
