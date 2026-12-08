# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "APS_DXA",
# META       "default_lakehouse_workspace_id": "11111111-1111-1111-1111-111111111111"
# META     }
# META   }
# META }

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
from pyspark.sql import functions as F

steps = (spark.table("bronze.ga4_event_steps")
         .select(F.trim("Event_Name").alias("Event_Name"), F.trim("Wizard").alias("Wizard"),
                 F.trim("Step_Name").alias("Step_Name"),
                 F.col("Step_Order").cast("int").alias("Step_Order"),
                 F.col("Total_Steps").cast("int").alias("Total_Steps")).dropDuplicates())
steps.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.ypp_event_steps")

results = (spark.table("bronze.ga4_event_results")
           .select(F.trim("Event_Name").alias("Event_Name"), F.trim("Step_Result_Code").alias("Step_Result_Code"),
                   F.trim("Step_Result_Description").alias("Step_Result_Description")).dropDuplicates())
results.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.ypp_event_results")
print(spark.table("silver.ypp_event_steps").count(), spark.table("silver.ypp_event_results").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
