# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ab828e65-e900-4293-ad01-721b095fa60f",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "ac06e1f5-623a-4da8-a5db-dc1386e6f999",
# META       "known_lakehouses": [
# META         {
# META           "id": "ab828e65-e900-4293-ad01-721b095fa60f"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

SILVER_TABLE_PATH = "abfss://ac06e1f5-623a-4da8-a5db-dc1386e6f999@onelake.dfs.fabric.microsoft.com/ec61679a-4346-4028-88f0-2851e1b53512/Tables/dbo/slv_orders"
CONTROL_TABLE_PATH = "abfss://ac06e1f5-623a-4da8-a5db-dc1386e6f999@onelake.dfs.fabric.microsoft.com/7245e68b-6704-4e47-9eb9-1a7ddf10058b/Tables/dbo/ctl_landing_log"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

SILVER_ROOT = SILVER_TABLE_PATH.rstrip("/").rsplit("/", 1)[0]
CTL_FILES = CONTROL_TABLE_PATH.rstrip("/").rsplit("/Tables", 1)[0] + "/Files"


def silver(name):
    return spark.read.format("delta").load(f"{SILVER_ROOT}/{name}")


def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"dbo.{name}")
    return spark.table(f"dbo.{name}")


fx = silver("slv_fx_rates").select(F.col("rate_date").alias("fx_date"), "usd_per_brl")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

orders = silver("slv_orders")
cmap = silver("slv_customer_map").select("customer_id", "customer_unique_id")
dimc = (spark.table("dbo.dim_customer")
        .select("customer_key", F.col("customer_unique_id").alias("dc_unique_id"), "valid_from", "valid_to", "geography_key"))

item_sum = (silver("slv_order_items").groupBy("order_id")
            .agg(F.count("*").alias("item_count"), F.sum("price").alias("items_value"),
                 F.sum("freight_value").alias("freight_total")))
pay_sum = (silver("slv_payments").groupBy("order_id")
           .agg(F.sum("payment_value").alias("payment_total"), F.count("*").alias("payment_count")))

o1 = orders.join(cmap, "customer_id", "left")
o2 = o1.join(dimc, (F.col("customer_unique_id") == F.col("dc_unique_id"))
             & (F.col("order_purchase_ts") >= F.col("valid_from"))
             & (F.col("order_purchase_ts") < F.col("valid_to")), "left")

fo = (o2.join(item_sum, "order_id", "left").join(pay_sum, "order_id", "left")
      .withColumn("order_date", F.to_date("order_purchase_ts"))
      .join(fx, F.col("order_date") == F.col("fx_date"), "left")
      .select("order_id", "customer_key", "customer_unique_id", "geography_key", "order_date", "order_status",
              F.date_format("order_purchase_ts", "yyyyMMdd").cast("int").alias("order_date_key"),
              "order_purchase_ts", "order_approved_ts", "order_delivered_carrier_ts",
              "order_delivered_customer_ts", "order_estimated_delivery_ts",
              F.coalesce("item_count", F.lit(0)).alias("item_count"),
              F.coalesce("items_value", F.lit(0)).alias("items_value"),
              F.coalesce("freight_total", F.lit(0)).alias("freight_total"),
              "payment_total",
              F.round(F.coalesce("items_value", F.lit(0)) * F.col("usd_per_brl"), 2).alias("items_value_usd"),
              F.datediff("order_delivered_customer_ts", "order_purchase_ts").alias("delivery_days"),
              F.datediff("order_delivered_customer_ts", "order_estimated_delivery_ts").alias("delay_days"),
              (F.col("order_status") == "delivered").alias("is_delivered"),
              (F.col("order_status") == "canceled").alias("is_canceled"),
              (~F.col("order_status").isin("canceled", "unavailable")).alias("is_sale"))
      .withColumn("is_late", F.col("delay_days") > 0))

fo = save(fo, "fact_orders")
print(f"fact_orders: {fo.count():,} | no customer version {fo.filter('customer_key IS NULL').count():,} | "
      f"no items {fo.filter('item_count = 0').count():,} | delivered {fo.filter('is_delivered').count():,} | "
      f"late {fo.filter('is_late').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fo = spark.table("dbo.fact_orders")
fo_keys = fo.select("order_id", "customer_key", "geography_key", "order_date_key", "order_date",
                    "order_status", "is_sale")

foi = (silver("slv_order_items").join(fo_keys, "order_id", "left")
       .join(fx, F.col("order_date") == F.col("fx_date"), "left")
       .select("order_id", "order_item_id", F.xxhash64("product_id").alias("product_key"),
               F.xxhash64("seller_id").alias("seller_key"), "customer_key", "geography_key", "order_date_key",
               "order_status", "is_sale", "shipping_limit_ts", "price", "freight_value",
               (F.col("price") + F.col("freight_value")).alias("item_total"),
               F.round(F.col("price") * F.col("usd_per_brl"), 2).alias("price_usd"),
               F.round(F.col("freight_value") * F.col("usd_per_brl"), 2).alias("freight_usd")))
foi = save(foi, "fact_order_items")

def orphans(fact, key, dim):
    return fact.select(key).distinct().join(spark.table(f"dbo.{dim}").select(key), key, "left_anti").count()

print(f"fact_order_items: {foi.count():,} | without an order {foi.filter('order_date_key IS NULL').count():,} | "
      f"unknown products {orphans(foi, 'product_key', 'dim_product')} | "
      f"unknown sellers {orphans(foi, 'seller_key', 'dim_seller')} | "
      f"sale items {foi.filter('is_sale').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fo_keys = spark.table("dbo.fact_orders").select("order_id", "customer_key", "order_date_key", "order_date")

fp = (silver("slv_payments").join(fo_keys, "order_id", "left")
      .join(fx, F.col("order_date") == F.col("fx_date"), "left")
      .select("order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value",
              F.round(F.col("payment_value") * F.col("usd_per_brl"), 2).alias("payment_value_usd"),
              "customer_key", "order_date_key"))
fp = save(fp, "fact_payments")

fr = (silver("slv_reviews").join(fo_keys.select("order_id", "customer_key", "order_date_key"), "order_id", "left")
      .select("review_id", "order_id", "review_score", "customer_key", "order_date_key",
              F.date_format("review_creation_ts", "yyyyMMdd").cast("int").alias("review_date_key"),
              (F.length(F.coalesce("review_comment_message", F.lit(""))) > 0).alias("has_comment"),
              F.round((F.col("review_answer_ts").cast("long") - F.col("review_creation_ts").cast("long")) / 3600.0, 1)
              .alias("response_hours")))
fr = save(fr, "fact_reviews")
print(f"fact_payments: {fp.count():,} | fact_reviews: {fr.count():,} | reviews without an order {fr.filter('order_date_key IS NULL').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fo = spark.table("dbo.fact_orders")
base = (fo.join(spark.table("dbo.dim_customer").select("customer_key", "state"), "customer_key", "left")
        .join(spark.table("dbo.dim_geography").select("geography_key", "region_name"), "geography_key", "left")
        .withColumn("state", F.coalesce("state", F.lit("unknown")))
        .withColumn("region_name", F.coalesce("region_name", F.lit("unknown"))))

def count_if(cond):
    return F.sum(F.when(cond, 1).otherwise(0))

agg = (base.groupBy("order_date_key", "state", "region_name")
       .agg(F.count("*").alias("orders"),
            count_if(F.col("is_sale")).alias("sale_orders"),
            F.sum("item_count").alias("items"),
            F.sum(F.when(F.col("is_sale"), F.col("items_value")).otherwise(0)).alias("gross_sales_brl"),
            F.sum(F.when(F.col("is_sale"), F.col("freight_total")).otherwise(0)).alias("freight_brl"),
            F.round(F.sum(F.when(F.col("is_sale"), F.col("items_value_usd")).otherwise(0)), 2).alias("gross_sales_usd"),
            count_if(F.col("is_canceled")).alias("canceled_orders"),
            count_if(F.col("is_delivered")).alias("delivered_orders"),
            count_if(F.col("is_late")).alias("late_orders"),
            F.round(F.avg("delivery_days"), 1).alias("avg_delivery_days")))
ag = save(agg, "agg_daily_sales")
print(f"agg_daily_sales: {ag.count():,} rows | orders in total {ag.agg(F.sum('orders')).collect()[0][0]:,} | "
      f"gross sales BRL {ag.agg(F.sum('gross_sales_brl')).collect()[0][0]:,.2f}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fo = spark.table("dbo.fact_orders")
paid = fo.select("order_id", "order_date_key", F.col("payment_total").alias("paid_amount"))
settled = silver("slv_settlement").select("order_id", F.col("total_amount").alias("settled_amount"))

rec = (paid.join(settled, "order_id", "full_outer")
       .withColumn("difference", F.round(F.col("paid_amount") - F.col("settled_amount"), 2))
       .withColumn("status",
                   F.when(F.col("paid_amount").isNull() & F.col("settled_amount").isNull(), "no_payment")
                    .when(F.col("settled_amount").isNull(), "missing_in_settlement")
                    .when(F.col("paid_amount").isNull(), "missing_in_payments")
                    .when(F.abs(F.col("difference")) > 0.01, "amount_mismatch")
                    .otherwise("matched")))

ex = save(rec.filter(~F.col("status").isin("matched", "no_payment")), "recon_payments_exceptions")

daily = (rec.filter("status <> 'no_payment'").groupBy("order_date_key")
         .agg(F.count("*").alias("orders_checked"),
              count_if(F.col("status") == "matched").alias("matched"),
              count_if(F.col("status") == "missing_in_settlement").alias("missing_in_settlement"),
              count_if(F.col("status") == "amount_mismatch").alias("amount_mismatch"),
              count_if(F.col("status") == "missing_in_payments").alias("missing_in_payments"),
              F.sum("paid_amount").alias("paid_total"), F.sum("settled_amount").alias("settled_total"))
         .withColumn("match_rate", F.round(F.col("matched") / F.col("orders_checked"), 4)))
rd = save(daily, "recon_payments")

print("reconciliation by status:")
rec.groupBy("status").count().orderBy("status").show()
key = spark.read.option("header", True).csv(f"{CTL_FILES}/answer_keys/settlement_injected_issues.csv")
print("answer key versus what the reconciliation found:")
(key.filter("issue_type IN ('missing', 'mismatch')")
    .join(ex.select("order_id", "status"), "order_id", "full_outer")
    .groupBy("issue_type", "status").count().orderBy("issue_type", "status").show())
print(f"recon_payments: {rd.count():,} days")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for t in ["dim_date", "dim_customer", "dim_product", "dim_seller", "dim_geography",
          "fact_orders", "fact_order_items", "fact_payments", "fact_reviews",
          "agg_daily_sales", "recon_payments", "recon_payments_exceptions"]:
    spark.sql(f"OPTIMIZE dbo.{t} VORDER")
    print("optimised", t)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
