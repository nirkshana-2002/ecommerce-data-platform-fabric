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

typed = bronze("brz_settlement").select(
    "order_id", "settlement_id",
    F.col("total_amount").cast("decimal(12,2)").alias("total_amount"),
    "payments", F.to_date("batch_date").alias("batch_date"), "currency", *META)

clean, rejected = run_quality_checks(typed, "settlement", ["order_id", "settlement_id"], RUN_ID)
dedup = dedupe_latest(clean, ["order_id"])
st = save(dedup.drop("payments").withColumn("_silver_ts", F.current_timestamp()), "slv_settlement")

sp = (dedup.select("order_id", "settlement_id", "batch_date", F.explode("payments").alias("p"))
      .select("order_id", "settlement_id", "batch_date",
              F.col("p.payment_sequential").cast("int").alias("payment_sequential"),
              F.col("p.method").alias("method"),
              F.col("p.installments").cast("int").alias("installments"),
              F.col("p.amount").cast("decimal(12,2)").alias("amount"),
              F.col("p.fee").cast("decimal(12,2)").alias("fee"),
              F.col("p.net").cast("decimal(12,2)").alias("net"))
      .withColumn("_silver_ts", F.current_timestamp()))
sps = save(sp, "slv_settlement_payments")

n = typed.count()
print(f"settlement: bronze {n:,} | rejected {rejected:,} | duplicates removed {n - rejected - st.count():,} | "
      f"silver {st.count():,} | payment lines {sps.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

fx = bronze("brz_fx_rates")
rows = []
for r in fx.select("raw_json", "_load_type", "_ingest_date", "_source_file", "_ingest_ts").collect():
    doc = json.loads(r["raw_json"])
    if isinstance(doc, list):
        doc = doc[0]
    if r["_load_type"] == "history":
        for day, cur in doc["rates"].items():
            rows.append((day, day, cur.get("USD"), r["_source_file"], r["_ingest_ts"]))
    else:
        rows.append((str(r["_ingest_date"]), doc["date"], doc["rates"].get("USD"),
                     r["_source_file"], r["_ingest_ts"]))

raw_rates = (spark.createDataFrame(
                rows, "rate_date string, effective_date string, usd_per_brl double, "
                      "_source_file string, _ingest_ts timestamp")
             .withColumn("rate_date", F.to_date("rate_date"))
             .withColumn("effective_date", F.to_date("effective_date")))
print("parsed rows:", raw_rates.count())

clean, rejected = run_quality_checks(raw_rates, "fx_rates", ["rate_date"], RUN_ID)
rates = dedupe_latest(clean, ["rate_date"])
print("rejected by rules:", rejected, "| after dedupe:", rates.count())
assert rates.count() > 0, "No FX rows left. Check dbo.dq_quarantine (entity fx_rates)"

lo, hi = rates.agg(F.min("rate_date"), F.max("rate_date")).collect()[0]
calendar = spark.range(1).select(F.explode(F.sequence(F.lit(lo), F.lit(hi))).alias("rate_date"))
fill = Window.orderBy("rate_date").rowsBetween(Window.unboundedPreceding, 0)
fx_daily = (calendar.join(rates.select("rate_date", "effective_date", "usd_per_brl"), "rate_date", "left")
            .withColumn("usd_per_brl", F.last("usd_per_brl", True).over(fill))
            .withColumn("effective_date", F.last("effective_date", True).over(fill))
            .withColumn("is_carried_forward", F.col("rate_date") != F.col("effective_date"))
            .withColumn("_silver_ts", F.current_timestamp()))
fxs = save(fx_daily, "slv_fx_rates")
print(f"fx: raw rates {raw_rates.count():,} | rejected {rejected:,} | calendar days {fxs.count():,} | "
      f"carried forward {fxs.filter('is_carried_forward').count():,} | {lo} to {hi}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

typed = bronze("brz_catalog").select(
    "product_id", "sku", "brand", "category_pt", "category_en",
    "weight_g", "length_cm", "height_cm", "width_cm",
    F.col("list_price").cast("decimal(12,2)").alias("list_price"),
    F.col("is_active").cast("boolean").alias("is_active"),
    F.col("snapshot_date").cast("date").alias("snapshot_date"), *META)

clean, rejected = run_quality_checks(typed, "catalog", ["product_id", "snapshot_date"], RUN_ID)
snaps = dedupe_latest(clean, ["product_id", "snapshot_date"])

wc = Window.partitionBy("product_id").orderBy("snapshot_date")
changed = (snaps.withColumn("rn", F.row_number().over(wc))
           .withColumn("prev_price", F.lag("list_price").over(wc))
           .withColumn("prev_active", F.lag("is_active").over(wc))
           .filter((F.col("rn") == 1) | (F.col("list_price") != F.col("prev_price"))
                   | (F.col("is_active") != F.col("prev_active")))
           .drop("rn", "prev_price", "prev_active"))

END_DATE = F.lit("9999-12-31").cast("date")
hist_c = (changed.withColumn("version_no", F.row_number().over(wc))
          .withColumn("valid_from", F.col("snapshot_date"))
          .withColumn("valid_to", F.coalesce(F.lead("snapshot_date").over(wc), END_DATE))
          .withColumn("is_current", F.col("valid_to") == END_DATE)
          .withColumn("_silver_ts", F.current_timestamp()))
h = save(hist_c, "slv_catalog_history")
cur = save(h.filter("is_current"), "slv_catalog_current")

ck = (spark.read.option("header", True).csv(f"{CTL_FILES}/answer_keys/catalog_changes.csv")
      .select(F.col("snapshot_date").cast("date").alias("snapshot_date"), "product_id").distinct()).alias("k")
matched = ck.join(h.filter("version_no > 1").alias("h"),
                  (F.col("k.product_id") == F.col("h.product_id")) & (F.col("k.snapshot_date") == F.col("h.valid_from"))).count()
print(f"catalog: bronze {typed.count():,} | rejected {rejected:,} | versions {h.count():,} | current {cur.count():,}")
print(f"answer key change events: {ck.count():,} | change versions in Silver: {h.filter('version_no > 1').count():,} | matched: {matched:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geo = bronze("brz_geolocation").select(
    F.col("geolocation_zip_code_prefix").alias("zip_code_prefix"),
    F.col("geolocation_lat").cast("double").alias("lat"),
    F.col("geolocation_lng").cast("double").alias("lng"),
    F.col("geolocation_city").alias("city"), F.col("geolocation_state").alias("state"))
inside = geo.filter("lat BETWEEN -34 AND 6 AND lng BETWEEN -74 AND -34")   # rough bounding box of Brazil
outside = geo.count() - inside.count()

avg = inside.groupBy("zip_code_prefix").agg(F.avg("lat").alias("lat"), F.avg("lng").alias("lng"),
                                            F.count("*").alias("sample_points"))
rank = Window.partitionBy("zip_code_prefix").orderBy(F.col("n").desc(), F.col("city"))
top_city = (inside.groupBy("zip_code_prefix", "city", "state").agg(F.count("*").alias("n"))
            .withColumn("r", F.row_number().over(rank)).filter("r = 1").select("zip_code_prefix", "city", "state"))
g = save(avg.join(top_city, "zip_code_prefix").withColumn("_silver_ts", F.current_timestamp()), "slv_geography")

reg = bronze("brz_ref_geography").select(
    F.col("sigla").alias("state_code"), F.col("nome").alias("state_name"),
    F.col("regiao.nome").alias("region_name"), F.col("regiao.sigla").alias("region_code"))
sr = save(reg.dropDuplicates(["state_code"]).withColumn("_silver_ts", F.current_timestamp()), "slv_state_region")
print(f"geography: points outside Brazil excluded {outside:,} | zip prefixes {g.count():,} | states {sr.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

typed = bronze("brz_seller_onboarding").select(
    "seller_id", "seller_state",
    F.expr("try_cast(onboarding_date as date)").alias("onboarding_date"),
    "account_manager", "tier",
    F.expr("try_cast(commission_pct as decimal(5,2))").alias("commission_pct"),
    "contract_type", *META)
clean, rej1 = run_quality_checks(typed, "seller_onboarding", ["seller_id"], RUN_ID)
so = save(dedupe_latest(clean, ["seller_id"]).withColumn("_silver_ts", F.current_timestamp()), "slv_seller_onboarding")

typed2 = bronze("brz_marketing_spend").select(
    F.expr("try_cast(month as date)").alias("month"), "channel",
    F.expr("try_cast(spend_brl as decimal(14,2))").alias("spend_brl"),
    F.expr("try_cast(impressions as bigint)").alias("impressions"),
    F.expr("try_cast(clicks as bigint)").alias("clicks"), *META)
clean2, rej2 = run_quality_checks(typed2, "marketing_spend", ["month", "channel"], RUN_ID)
ms = save(dedupe_latest(clean2, ["month", "channel"]).withColumn("_silver_ts", F.current_timestamp()), "slv_marketing_spend")
print(f"seller_onboarding: bronze {typed.count():,} | rejected {rej1:,} | silver {so.count():,}")
print(f"marketing_spend: bronze {typed2.count():,} | rejected {rej2:,} | silver {ms.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

paid = spark.table("dbo.slv_payments").groupBy("order_id").agg(F.sum("payment_value").alias("paid"))
settled = spark.table("dbo.slv_settlement").select("order_id", F.col("total_amount").alias("settled"))
r = paid.join(settled, "order_id", "full_outer")
print("orders paid but missing in settlement:", r.filter("settled IS NULL").count())
print("amount differs:", r.filter("settled IS NOT NULL AND paid IS NOT NULL AND abs(paid - settled) > 0.01").count())
print("settled but no payment:", r.filter("paid IS NULL").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

typed = bronze("brz_customer_reference").select(
    "customer_id", "customer_unique_id",
    F.col("customer_zip_code_prefix").alias("zip_code_prefix"),
    F.col("customer_city").alias("city"), F.col("customer_state").alias("state"), *META)
clean, rejected = run_quality_checks(typed, "customer_reference", ["customer_id"], RUN_ID)
cm = save(dedupe_latest(clean, ["customer_id"]).withColumn("_silver_ts", F.current_timestamp()), "slv_customer_map")

orders_no_map = spark.table("dbo.slv_orders").join(cm.select("customer_id"), "customer_id", "left_anti").count()
people_no_history = (cm.select("customer_unique_id").distinct()
                     .join(spark.table("dbo.slv_customer").select("customer_unique_id").distinct(),
                           "customer_unique_id", "left_anti").count())
print(f"customer map: rows {cm.count():,} | people {cm.select('customer_unique_id').distinct().count():,} | "
      f"rejected {rejected:,} | orders without a map row {orders_no_map:,} | people without history {people_no_history:,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
