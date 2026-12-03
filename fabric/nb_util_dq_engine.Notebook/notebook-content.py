# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

from datetime import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F


def table_exists(name):
    try:
        spark.table(name)
        return True
    except Exception:
        return False


def load_rules(entity):
    rows = (spark.read.format("delta").load(f"{CTL_ROOT}/ctl_dq_rules")
            .filter((F.col("entity") == entity) & (F.col("enabled") == True)).collect())
    return [(r.rule_name, r.valid_condition, r.severity) for r in rows]


def run_quality_checks(df, entity, key_cols, run_id):
    """Test every rule. Returns the rows without 'reject' failures and the number rejected."""
    rules = load_rules(entity)
    original_cols = df.columns
    tags = [f"{name}|{sev}" for name, cond, sev in rules]
    failures = [F.when(~F.coalesce(F.expr(cond), F.lit(False)), F.lit(tag))
                for (name, cond, sev), tag in zip(rules, tags)]

    checked = df.withColumn("_dq_failed", F.filter(F.array(*failures), lambda x: x.isNotNull())).cache()
    rejected = F.exists("_dq_failed", lambda x: x.endswith("|reject"))

    # one pass: total rows and failures per rule
    aggs = [F.sum(F.when(F.array_contains("_dq_failed", t), 1).otherwise(0)).alias(f"r{i}")
            for i, t in enumerate(tags)]
    counts = checked.agg(F.count(F.lit(1)).alias("total"), *aggs).collect()[0]

    results = [(run_id, entity, name, sev, int(counts["total"]), int(counts[f"r{i}"]), datetime.utcnow())
               for i, (name, cond, sev) in enumerate(rules)]
    spark.createDataFrame(
        results,
        "run_id string, entity string, rule_name string, severity string, "
        "rows_checked long, rows_failed long, run_ts timestamp",
    ).write.format("delta").mode("append").saveAsTable("dbo.dq_results")

    bad = checked.filter(rejected)
    quarantine = bad.select(
        F.lit(entity).alias("entity"),
        F.col("_source_file").alias("source_file"),
        F.concat_ws("|", *[F.col(c).cast("string") for c in key_cols]).alias("row_key"),
        F.array_join(F.transform("_dq_failed", lambda x: F.split(x, r"\|")[0]), ",").alias("failed_rules"),
        F.to_json(F.struct(*[F.col(c) for c in original_cols])).alias("row_json"),
        F.lit(run_id).alias("run_id"),
        F.current_timestamp().alias("quarantined_ts"),
    )
    if table_exists("dbo.dq_quarantine"):
        spark.sql(f"DELETE FROM dbo.dq_quarantine WHERE entity = '{entity}'")
    quarantine.write.format("delta").mode("append").saveAsTable("dbo.dq_quarantine")

    clean = checked.filter(~rejected).drop("_dq_failed")
    return clean, int(bad.count())


def dedupe_latest(df, key_cols):
    """Keep one row per business key: the most recently delivered one."""
    w = Window.partitionBy(*key_cols).orderBy(F.col("_ingest_ts").desc(), F.col("_source_file").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
