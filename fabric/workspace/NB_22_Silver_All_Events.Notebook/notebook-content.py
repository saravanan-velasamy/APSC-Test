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

# PARAMETERS CELL ********************

full_refresh = False   # True = rebuild the table from scratch

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Silver: Incorta transformer Digital_Experience_Analytics_Schema.All_Events (Spark SQL, same logic;
# source tables now read from bronze.*, other transformed tables from silver.*)
TARGET = "silver.all_events"
WM_COL = "Modified"
RELOAD_FROM_WM = False
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

FULL_SQL = r"""SELECT
    E.Id as EventIdentifier,
    E.ClientId,
    EP.EventId,
    E.Created,
    E.Name as EventName,
    E.OccurredOn AS EventTime,
    E.Plancode as PensionPlan,
    E.MemberId AS MemberIdentifier,
    EP.Name AS EventParameter,
    EP.Value AS ParameterValue,
    to_date(E.OccurredOn) AS EventDate,
    E.Modified
FROM
    bronze.apsplananalytics_events E
    LEFT JOIN bronze.apsplananalytics_eventparameters EP ON E.Id = EP.EventId
    WHERE E.Name <> 'EmployerLogin' AND upper(EP.Value) NOT LIKE '%/PAGE/EMPLOYER-HUB%'
    AND upper(EP.Value) NOT LIKE '%/PAGE/ER-%'
"""

INCR_SQL = r"""SELECT
    E.Id as EventIdentifier,
    E.ClientId,
    EP.EventId,
    E.Created,
    E.Name as EventName,
    E.OccurredOn AS EventTime,
    E.Plancode as PensionPlan,
    E.MemberId AS MemberIdentifier,
    EP.Name AS EventParameter,
    EP.Value AS ParameterValue,
    to_date(E.OccurredOn) AS EventDate,
    E.Modified
FROM
    bronze.apsplananalytics_events E
    LEFT JOIN bronze.apsplananalytics_eventparameters EP ON E.Id = EP.EventId
    WHERE E.Name <> 'EmployerLogin' AND upper(EP.Value) NOT LIKE '%/PAGE/EMPLOYER-HUB%'
    AND upper(EP.Value) NOT LIKE '%/PAGE/ER-%' AND E.Modified > __WM__
"""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def _run(sql):
    return spark.sql(sql)

wm = None
if not full_refresh and spark.catalog.tableExists(TARGET):
    wm = _run(f"SELECT MAX({WM_COL}) FROM {TARGET}").first()[0]

if INCR_SQL is None or wm is None:
    print(f"[{TARGET}] FULL load")
    (_run(FULL_SQL).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TARGET))
else:
    lit = "'" + str(wm) + "'"
    print(f"[{TARGET}] INCREMENTAL load, watermark {WM_COL} {'>=' if RELOAD_FROM_WM else '>'} {lit}")
    if RELOAD_FROM_WM:
        # date-grain watermark: re-load the boundary day so the load is idempotent
        _run(f"DELETE FROM {TARGET} WHERE {WM_COL} >= {lit}")
    _run(INCR_SQL.replace("__WM__", lit)).write.mode("append").saveAsTable(TARGET)

print(f"[{TARGET}] rows:", spark.table(TARGET).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
