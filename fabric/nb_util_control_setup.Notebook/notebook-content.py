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

import json
from pyspark.sql.types import BooleanType, StringType, StructField, StructType

csv_opts = json.dumps({})
rows = [
    # source_system, entity, file_format, target_table, options, enabled
    ("olist_files", "orders", "csv", "brz_orders", csv_opts, True),
    ("olist_files", "order_items", "csv", "brz_order_items", csv_opts, True),
    ("olist_files", "order_payments", "csv", "brz_payments", csv_opts, True),
    ("olist_files", "order_reviews", "csv", "brz_reviews", csv_opts, True),
    ("olist_files", "geolocation", "csv", "brz_geolocation", csv_opts, True),
    ("olist_files", "product_category_translation", "csv", "brz_category_translation", csv_opts, True),
    ("finance_settlement", "settlements", "json", "brz_settlement", json.dumps({"explode": "orders"}), True),
    ("partner_catalog", "catalog", "parquet", "brz_catalog", json.dumps({}), True),
    ("marketing_excel", "marketing_spend", "excel", "brz_marketing_spend", json.dumps({"sheet": "Spend", "skiprows": 2}), True),
    ("marketing_excel", "seller_onboarding", "excel", "brz_seller_onboarding", json.dumps({"sheet": "Sellers", "skiprows": 2}), True),
    ("ibge_api", "states", "json", "brz_ref_geography", json.dumps({}), True),
    ("fx_api", "rates", "json_raw", "brz_fx_rates", json.dumps({}), True),
]
schema = StructType([
    StructField("source_system", StringType()),
    StructField("entity", StringType()),
    StructField("file_format", StringType()),
    StructField("target_table", StringType()),
    StructField("options", StringType()),
    StructField("enabled", BooleanType()),
])
(spark.createDataFrame(rows, schema)
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("dbo.ctl_source_config"))

spark.sql("""
CREATE TABLE IF NOT EXISTS dbo.audit_pipeline_runs (
    run_id          STRING,
    notebook        STRING,
    source_system   STRING,
    entity          STRING,
    target_table    STRING,
    files_processed INT,
    rows_loaded     BIGINT,
    status          STRING,
    message         STRING,
    start_ts        TIMESTAMP,
    end_ts          TIMESTAMP
) USING DELTA
""")

spark.table("dbo.ctl_source_config").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
