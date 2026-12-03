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


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

SILVER_ROOT = SILVER_TABLE_PATH.rstrip("/").rsplit("/", 1)[0]


def silver(name):
    return spark.read.format("delta").load(f"{SILVER_ROOT}/{name}")


def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"dbo.{name}")
    return spark.table(f"dbo.{name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_date = (spark.range(1).select(F.explode(F.sequence(F.lit("2016-01-01").cast("date"), F.lit("2018-12-31").cast("date"))).alias("date"))
            .select(F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"), "date",
                    F.year("date").alias("year"), F.quarter("date").alias("quarter"),
                    F.month("date").alias("month"), F.date_format("date", "MMMM").alias("month_name"),
                    F.date_format("date", "yyyy-MM").alias("year_month"),
                    F.dayofmonth("date").alias("day"), F.dayofweek("date").alias("day_of_week"),
                    F.date_format("date", "EEEE").alias("day_name"), F.weekofyear("date").alias("week_of_year"),
                    F.dayofweek("date").isin(1, 7).alias("is_weekend")))
dd = save(dim_date, "dim_date")

geo = (silver("slv_geography").join(silver("slv_state_region"), F.col("state") == F.col("state_code"), "left")
       .select(F.xxhash64("zip_code_prefix").alias("geography_key"), "zip_code_prefix", "city", "state",
               "state_name", "region_name", "region_code", "lat", "lng"))
unknown = spark.createDataFrame(
    [(-1, "unknown", "unknown", "unknown", "unknown", "unknown", "unknown", None, None)],
    "geography_key long, zip_code_prefix string, city string, state string, state_name string, "
    "region_name string, region_code string, lat double, lng double")
dg = save(geo.unionByName(unknown), "dim_geography")
print(f"dim_date {dd.count():,} | dim_geography {dg.count():,} (includes 1 unknown row)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

known_geo = spark.table("dbo.dim_geography").select(
    F.col("zip_code_prefix").alias("g_zip"), F.col("geography_key").alias("g_key"))

c = silver("slv_customer").join(known_geo, F.col("zip_code_prefix") == F.col("g_zip"), "left")
dim_customer = c.select(
    F.col("customer_version_key").alias("customer_key"), "customer_unique_id", "version_no",
    "valid_from", "valid_to", "is_current", "zip_code_prefix", "city", "state",
    F.coalesce("g_key", F.lit(-1)).alias("geography_key"), "created_at",
    F.regexp_replace("full_name", r"(?<=\S)\S", "*").alias("customer_name_masked"),
    F.concat(F.substring("email", 1, 1), F.lit("***@"), F.split("email", "@").getItem(1)).alias("email_masked"))
dc = save(dim_customer, "dim_customer")
print(f"dim_customer {dc.count():,} | current {dc.filter('is_current').count():,} | "
      f"pointing to unknown geography {dc.filter('geography_key = -1').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

cat = silver("slv_catalog_current").select("product_id", "sku", "brand", "list_price", "is_active")
dim_product = (silver("slv_products").join(cat, "product_id", "left")
               .select(F.xxhash64("product_id").alias("product_key"), "product_id",
                       "category_name_pt", "category_name_en",
                       "previous_category_name_pt", "previous_category_name_en", "category_changed_ts",
                       "sku", "brand", "list_price", "is_active", "photos_qty", "weight_g",
                       "length_cm", "height_cm", "width_cm",
                       (F.col("length_cm") * F.col("height_cm") * F.col("width_cm")).alias("volume_cm3"),
                       F.when(F.col("weight_g").isNull(), "unknown").when(F.col("weight_g") < 500, "light")
                        .when(F.col("weight_g") < 5000, "medium").otherwise("heavy").alias("weight_class")))
dp = save(dim_product, "dim_product")

ob = silver("slv_seller_onboarding").select("seller_id", "onboarding_date", "account_manager", "tier",
                                            "commission_pct", "contract_type")
dim_seller = (silver("slv_sellers").join(ob, "seller_id", "left")
              .join(known_geo, F.col("zip_code_prefix") == F.col("g_zip"), "left")
              .select(F.xxhash64("seller_id").alias("seller_key"), "seller_id", "zip_code_prefix", "city", "state",
                      F.coalesce("g_key", F.lit(-1)).alias("geography_key"),
                      "onboarding_date", "account_manager", "tier", "commission_pct", "contract_type"))
ds = save(dim_seller, "dim_seller")
print(f"dim_product {dp.count():,} | dim_seller {ds.count():,} | "
      f"sellers pointing to unknown geography {ds.filter('geography_key = -1').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

for name, key in [("dim_customer", "customer_key"), ("dim_product", "product_key"),
                  ("dim_seller", "seller_key"), ("dim_geography", "geography_key")]:
    t = spark.table(f"dbo.{name}")
    print(f"{name}: rows {t.count():,} | distinct keys {t.select(key).distinct().count():,}")

for name in ["dim_customer", "dim_seller"]:
    t = spark.table(f"dbo.{name}")
    orphan = (t.select("geography_key").distinct()
              .join(spark.table("dbo.dim_geography").select("geography_key"), "geography_key", "left_anti").count())
    print(f"{name}: geography keys with no dim_geography row {orphan}")
         

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
