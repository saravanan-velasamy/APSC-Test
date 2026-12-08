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

# Silver: Incorta transformer Digital_Experience_Analytics_Schema.YPP_Events (Spark SQL, same logic;
# source tables now read from bronze.*, other transformed tables from silver.*)
TARGET = "silver.ypp_events"
WM_COL = "Created"
RELOAD_FROM_WM = False
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

FULL_SQL = r"""WITH AllEvents AS (
    SELECT
        EventName,
        EventIdentifier,
        ClientId,
        Created,
        EventTime,
        PensionPlan,
        MemberIdentifier,
        MIN(
            CASE
                EventParameter
                WHEN 'customEvent:stepname' THEN ParameterValue
            END
        ) AS StepName,
        MIN(
            CASE
                EventParameter
                WHEN 'customEvent:result' THEN ParameterValue
            END
        ) AS StepResult
    FROM
        silver.all_events AS AE
    WHERE
        EventParameter IN ('customEvent:stepname', 'customEvent:result')
    GROUP BY
        EventIdentifier,
        EventName,
        EventTime,
        ClientId,
        Created,
        PensionPlan,
        MemberIdentifier
)
SELECT
    DISTINCT EventIdentifier,
    ClientId,
    Created,
    EventName,
    EventTime,
    PensionPlan,
    MemberIdentifier,
    StepName,
    StepResult,
    er.Step_Result_Description AS StepResultDescription,
    CASE
        WHEN isnull(es.Step_Order) THEN 0
        ELSE es.Step_Order
    END AS StepOrder,
    es.Total_Steps AS MaximumSteps,
    to_date(EventTime) AS EventDate
FROM
    AllEvents ae
    LEFT JOIN silver.ypp_event_steps es ON ae.EventName = es.Event_Name
    AND ae.StepName = es.Step_Name

    LEFT JOIN silver.ypp_event_results er ON ae.EventName = er.Event_Name
    AND AE.StepResult=er.Step_Result_Code
"""

INCR_SQL = r"""WITH AllEvents AS (
    SELECT
        EventName,
        EventIdentifier,
        ClientId,
        Created,
        EventTime,
        PensionPlan,
        MemberIdentifier,
        MIN(
            CASE
                EventParameter
                WHEN 'customEvent:stepname' THEN ParameterValue
            END
        ) AS StepName,
        MIN(
            CASE
                EventParameter
                WHEN 'customEvent:result' THEN ParameterValue
            END
        ) AS StepResult
    FROM
        silver.all_events AS AE
    WHERE
        EventParameter IN ('customEvent:stepname', 'customEvent:result')
        AND Created > __WM__
    GROUP BY
        EventIdentifier,
        EventName,
        EventTime,
        ClientId,
        Created,
        PensionPlan,
        MemberIdentifier
)
SELECT
    DISTINCT EventIdentifier,
    ClientId,
    Created,
    EventName,
    EventTime,
    PensionPlan,
    MemberIdentifier,
    StepName,
    StepResult,
    er.Step_Result_Description AS StepResultDescription,
    CASE
        WHEN isnull(es.Step_Order) THEN 0
        ELSE es.Step_Order
    END AS StepOrder,
    es.Total_Steps AS MaximumSteps,
    to_date(EventTime) AS EventDate
FROM
    AllEvents ae
    LEFT JOIN silver.ypp_event_steps es ON AE.EventName = ES.Event_Name
    AND ae.StepName = es.Step_Name
    
    LEFT JOIN silver.ypp_event_results er ON ae.EventName = er.Event_Name
    AND AE.StepResult=er.Step_Result_Code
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
