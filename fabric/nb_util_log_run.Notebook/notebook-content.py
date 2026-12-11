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

# PARAMETERS CELL ********************

run_id = ""
pipeline_name = ""
status = ""
message = ""


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime, timezone

row = [(run_id, pipeline_name, "pipeline", "daily_load", None, None, None,
        status, (message or "")[:1000],
        datetime.now(timezone.utc), datetime.now(timezone.utc))]
schema = ("run_id string, notebook string, source_system string, entity string, target_table string, "
          "files_processed int, rows_loaded long, status string, message string, "
          "start_ts timestamp, end_ts timestamp")
spark.createDataFrame(row, schema).write.format("delta").mode("append").saveAsTable("dbo.audit_pipeline_runs")
print(status, run_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
