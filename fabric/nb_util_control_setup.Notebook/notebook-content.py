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
    ("oms_sql", "customers", "parquet", "brz_customers", json.dumps({}), True),
    ("oms_sql", "products", "parquet", "brz_products", json.dumps({}), True),
    ("oms_sql", "sellers", "parquet", "brz_sellers", json.dumps({}), True),
    ("olist_files", "customer_reference", "csv", "brz_customer_reference", csv_opts, True),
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

# CELL ********************

dq_rules = [
    # entity, rule_name, valid_condition (SQL: TRUE when the row is valid), severity, enabled
    ("orders", "order_id_not_null", "order_id IS NOT NULL", "reject", True),
    ("orders", "customer_id_not_null", "customer_id IS NOT NULL", "reject", True),
    ("orders", "purchase_ts_valid", "order_purchase_ts IS NOT NULL", "reject", True),
    ("orders", "status_allowed",
     "order_status IN ('delivered','shipped','canceled','unavailable','invoiced','processing','created','approved')",
     "reject", True),
    ("orders", "delivery_after_purchase",
     "order_delivered_customer_ts IS NULL OR order_delivered_customer_ts >= order_purchase_ts", "reject", True),
    ("orders", "estimated_delivery_after_purchase",
     "order_estimated_delivery_ts IS NULL OR order_estimated_delivery_ts >= order_purchase_ts", "warn", True),

    ("order_items", "order_id_not_null", "order_id IS NOT NULL", "reject", True),
    ("order_items", "product_id_not_null", "product_id IS NOT NULL", "reject", True),
    ("order_items", "price_non_negative", "price IS NOT NULL AND price >= 0", "reject", True),
    ("order_items", "freight_non_negative", "freight_value IS NOT NULL AND freight_value >= 0", "reject", True),
    ("order_payments", "order_id_not_null", "order_id IS NOT NULL", "reject", True),
    ("order_payments", "payment_type_allowed",
     "payment_type IN ('credit_card','boleto','voucher','debit_card','not_defined')", "reject", True),
    ("order_payments", "payment_value_non_negative",
     "payment_value IS NOT NULL AND payment_value >= 0", "reject", True),
    ("customers", "customer_unique_id_not_null", "customer_unique_id IS NOT NULL", "reject", True),
    ("customers", "updated_at_not_null", "updated_at IS NOT NULL", "reject", True),
    ("customers", "state_two_letters", "state IS NOT NULL AND length(state) = 2", "reject", True),
    ("customers", "email_has_at_sign", "email IS NULL OR email LIKE '%@%'", "warn", True),
    ("products", "product_id_not_null", "product_id IS NOT NULL", "reject", True),
    ("products", "weight_non_negative", "weight_g IS NULL OR weight_g >= 0", "warn", True),
    ("sellers", "seller_id_not_null", "seller_id IS NOT NULL", "reject", True),
    ("reviews", "review_id_not_null", "review_id IS NOT NULL", "reject", True),
    ("reviews", "order_id_not_null", "order_id IS NOT NULL", "reject", True),
    ("reviews", "score_between_1_and_5", "review_score IS NOT NULL AND review_score BETWEEN 1 AND 5", "reject", True),
    ("settlement", "order_id_not_null", "order_id IS NOT NULL", "reject", True),
    ("settlement", "total_amount_non_negative", "total_amount IS NOT NULL AND total_amount >= 0", "reject", True),
    ("settlement", "has_payments", "payments IS NOT NULL AND size(payments) > 0", "reject", True),
    ("settlement", "total_matches_payments",
     "abs(CAST(total_amount AS DOUBLE) - aggregate(payments, CAST(0 AS DOUBLE), (acc, p) -> acc + p.amount)) < 0.02",
     "reject", True),
    ("fx_rates", "usd_rate_positive", "usd_per_brl IS NOT NULL AND usd_per_brl > 0", "reject", True),
    ("catalog", "product_id_not_null", "product_id IS NOT NULL", "reject", True),
    ("catalog", "list_price_positive", "list_price IS NOT NULL AND list_price > 0", "reject", True),
    ("seller_onboarding", "seller_id_not_null", "seller_id IS NOT NULL", "reject", True),
    ("seller_onboarding", "commission_in_range", "commission_pct IS NOT NULL AND commission_pct BETWEEN 0 AND 100", "reject", True),
    ("marketing_spend", "channel_not_null", "channel IS NOT NULL", "reject", True),
    ("marketing_spend", "spend_non_negative", "spend_brl IS NOT NULL AND spend_brl >= 0", "reject", True),
    ("customer_reference", "customer_id_not_null", "customer_id IS NOT NULL", "reject", True),
    ("customer_reference", "customer_unique_id_not_null", "customer_unique_id IS NOT NULL", "reject", True),
]
dq_schema = "entity string, rule_name string, valid_condition string, severity string, enabled boolean"
(spark.createDataFrame(dq_rules, dq_schema)
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("dbo.ctl_dq_rules"))
spark.table("dbo.ctl_dq_rules").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
