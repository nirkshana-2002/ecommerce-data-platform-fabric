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

from pyspark.sql import Window
from pyspark.sql import functions as F

BRONZE_ROOT = BRONZE_TABLE_PATH.rstrip("/").rsplit("/", 1)[0]
CTL_ROOT = CONTROL_TABLE_PATH.rstrip("/").rsplit("/", 1)[0]
CTL_FILES = CTL_ROOT.rsplit("/Tables", 1)[0] + "/Files"
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
META = ["_source_system", "_source_file", "_ingest_date", "_load_type", "_ingest_ts", "_batch_id"]
END = F.lit("9999-12-31 23:59:59").cast("timestamp")


def bronze(name):
    return spark.read.format("delta").load(f"{BRONZE_ROOT}/{name}")


def tsc(col, alias):
    return F.expr(f"try_cast({col} as timestamp)").alias(alias)


def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"dbo.{name}")
    return spark.table(f"dbo.{name}")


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

typed = bronze("brz_customers").select(
    "customer_unique_id", "full_name", "email", "phone", "zip_code_prefix", "city", "state",
    F.col("created_at").cast("timestamp").alias("created_at"),
    F.col("updated_at").cast("timestamp").alias("updated_at"), *META)

clean, rejected = run_quality_checks(typed, "customers", ["customer_unique_id", "updated_at"], RUN_ID)
versions = dedupe_latest(clean, ["customer_unique_id", "updated_at"])

w = Window.partitionBy("customer_unique_id").orderBy("updated_at")
dim = (versions
       .withColumn("version_no", F.row_number().over(w))
       .withColumn("valid_from", F.when(F.col("version_no") == 1, F.col("created_at")).otherwise(F.col("updated_at")))
       .withColumn("valid_to", F.coalesce(F.lead("updated_at").over(w), END))
       .withColumn("is_current", F.col("valid_to") == END)
       .withColumn("customer_version_key", F.xxhash64("customer_unique_id", "valid_from"))
       .withColumn("_silver_ts", F.current_timestamp()))

s = save(dim, "slv_customer")
print(f"customers: bronze {typed.count():,} | rejected {rejected:,} | versions {s.count():,} | "
      f"people {s.select('customer_unique_id').distinct().count():,} | current {s.filter('is_current').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

key = (spark.read.option("header", True).csv(f"{CTL_FILES}/answer_keys/customer_address_changes.csv")
       .select("customer_unique_id", F.col("change_ts").cast("timestamp").alias("change_ts"), "old_zip", "new_zip"))
k, d = key.alias("k"), spark.table("dbo.slv_customer").alias("d")
same = F.col("k.customer_unique_id") == F.col("d.customer_unique_id")
new_ok = k.join(d, same & (F.col("k.change_ts") == F.col("d.updated_at")) & (F.col("k.new_zip") == F.col("d.zip_code_prefix"))).count()
old_ok = k.join(d, same & (F.col("k.change_ts") == F.col("d.valid_to")) & (F.col("k.old_zip") == F.col("d.zip_code_prefix"))).count()
print(f"answer key rows: {key.count():,} | new address found: {new_ok:,} | old address found before it: {old_ok:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

typed = bronze("brz_products").select(
    "product_id", "category_name_pt",
    F.col("photos_qty").cast("decimal(10,2)").alias("photos_qty"),
    F.col("weight_g").cast("decimal(10,2)").alias("weight_g"),
    F.col("length_cm").cast("decimal(10,2)").alias("length_cm"),
    F.col("height_cm").cast("decimal(10,2)").alias("height_cm"),
    F.col("width_cm").cast("decimal(10,2)").alias("width_cm"),
    F.col("updated_at").cast("timestamp").alias("updated_at"), *META)

clean, rejected = run_quality_checks(typed, "products", ["product_id", "updated_at"], RUN_ID)
versions = dedupe_latest(clean, ["product_id", "updated_at"])

oldest_first = Window.partitionBy("product_id").orderBy("updated_at")
newest_first = Window.partitionBy("product_id").orderBy(F.col("updated_at").desc())

v = (versions
     .withColumn("rn", F.row_number().over(oldest_first))
     .withColumn("prev_category", F.lag("category_name_pt").over(oldest_first))
     .withColumn("is_change", (F.col("rn") > 1) & ~F.col("category_name_pt").eqNullSafe(F.col("prev_category"))))

# the most recent category change of each product (Type 3 keeps only this one)
last_change = (v.filter("is_change")
               .withColumn("rn_c", F.row_number().over(newest_first)).filter("rn_c = 1")
               .select("product_id",
                       F.col("prev_category").alias("previous_category_name_pt"),
                       F.col("updated_at").alias("category_changed_ts")))

translation = bronze("brz_category_translation").select(
    F.col("product_category_name").alias("pt"), F.col("product_category_name_english").alias("en"))
t_current = translation.select(F.col("pt").alias("category_name_pt"), F.col("en").alias("category_name_en"))
t_previous = translation.select(F.col("pt").alias("previous_category_name_pt"),
                                F.col("en").alias("previous_category_name_en"))

current = (v.withColumn("rn_latest", F.row_number().over(newest_first)).filter("rn_latest = 1")
           .drop("rn", "rn_latest", "prev_category", "is_change")
           .join(last_change, "product_id", "left")
           .join(t_current, "category_name_pt", "left")
           .join(t_previous, "previous_category_name_pt", "left")
           .withColumn("category_name_en", F.coalesce("category_name_en", F.lit("unknown")))
           .withColumn("_silver_ts", F.current_timestamp()))
p = save(current, "slv_products")

pk = (spark.read.option("header", True).csv(f"{CTL_FILES}/answer_keys/product_category_changes.csv")
      .select("product_id", F.col("change_ts").cast("timestamp").alias("change_ts"),
              "new_category_name_pt", "old_category_name_pt")).alias("k")
matched = pk.join(p.alias("c"),
                  (F.col("k.product_id") == F.col("c.product_id"))
                  & (F.col("k.change_ts") == F.col("c.category_changed_ts"))
                  & (F.col("k.new_category_name_pt") == F.col("c.category_name_pt"))
                  & (F.col("k.old_category_name_pt").eqNullSafe(F.col("c.previous_category_name_pt")))).count()
print(f"products: bronze {typed.count():,} | rejected {rejected:,} | current {p.count():,} | "
      f"with a category change {p.filter('category_changed_ts IS NOT NULL').count():,} | matched answer key {matched:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

typed = bronze("brz_sellers").select(
    "seller_id", "zip_code_prefix", "city", "state",
    F.col("updated_at").cast("timestamp").alias("updated_at"), *META)
clean, rejected = run_quality_checks(typed, "sellers", ["seller_id"], RUN_ID)
sel = save(dedupe_latest(clean, ["seller_id"]).withColumn("_silver_ts", F.current_timestamp()), "slv_sellers")
print(f"sellers: bronze {typed.count():,} | rejected {rejected:,} | silver {sel.count():,}")

typed = bronze("brz_reviews").select(
    "review_id", "order_id",
    F.expr("try_cast(review_score as int)").alias("review_score"),
    "review_comment_title", "review_comment_message",
    tsc("review_creation_date", "review_creation_ts"),
    tsc("review_answer_timestamp", "review_answer_ts"), *META)
clean, rejected = run_quality_checks(typed, "reviews", ["review_id", "order_id"], RUN_ID)
rev = save(dedupe_latest(clean, ["review_id", "order_id"]).withColumn("_silver_ts", F.current_timestamp()), "slv_reviews")
print(f"reviews: bronze {typed.count():,} | rejected {rejected:,} | silver {rev.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
