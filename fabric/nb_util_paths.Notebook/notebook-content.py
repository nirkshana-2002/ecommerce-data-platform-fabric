# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

def _lakehouse_root(name):
    """OneLake address of a lakehouse in THIS workspace (dev, test or prod)."""
    return notebookutils.lakehouse.get(name)["properties"]["abfsPath"].rstrip("/")


LANDING_ROOT = _lakehouse_root("lh_landing") + "/Files/landing"
CTL_LOG_PATH = _lakehouse_root("lh_control") + "/Tables/dbo/ctl_landing_log"
CONTROL_TABLE_PATH = CTL_LOG_PATH
BRONZE_TABLE_PATH = _lakehouse_root("lh_bronze") + "/Tables/dbo/brz_orders"
SILVER_TABLE_PATH = _lakehouse_root("lh_silver") + "/Tables/dbo/slv_orders"
LOG_TABLE = "dbo.ctl_landing_log"

print("Landing :", LANDING_ROOT)
print("Control :", CTL_LOG_PATH)
print("Bronze  :", BRONZE_TABLE_PATH)
print("Silver  :", SILVER_TABLE_PATH)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
