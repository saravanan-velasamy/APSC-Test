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

# Silver: Incorta transformer Digital_Experience_Analytics_Schema.Website_Events (Spark SQL, same logic;
# source tables now read from bronze.*, other transformed tables from silver.*)
TARGET = "silver.website_events"
WM_COL = "Created"
RELOAD_FROM_WM = False
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

FULL_SQL = r"""SELECT
    EventIdentifier,
    ClientId,
    Created,
    EventName,
    EventTime,
    IF(PensionPlan='PSMPP','CMPP',PensionPlan) AS PensionPlan,
    MemberIdentifier,
    MIN(
        CASE
            EventParameter
            WHEN 'hostName' THEN ParameterValue
        END
    ) AS HostName,
    MIN(
        CASE
            EventParameter
            WHEN 'pagePath' THEN ParameterValue
        END
    ) AS PagePath,
    MIN(
        CASE
            EventParameter
            WHEN 'pageLocation' THEN ParameterValue
        END
    ) AS PageLocation,
    MIN(
        CASE
            EventParameter
            WHEN 'pageTitle' THEN ParameterValue
        END
    ) AS PageTitle,
    MIN(
        CASE
            EventParameter
            WHEN 'pageReferrer' THEN ParameterValue
        END
    ) AS PageReferrer,
    MIN(
        CASE
            EventParameter
            WHEN 'userEngagementDuration' THEN ParameterValue
        END
    ) AS UserEngagementDuration,
    MIN(
        CASE
            EventParameter
            WHEN 'customEvent:link_url' THEN ParameterValue
        END
    ) AS LinkUrl,
    MIN(
        CASE
            WHEN EventParameter not in (
                'hostName',
                'pagePath',
                'pageLocation',
                'pageTitle',
                'pageReferrer',
                'customEvent:link_url',
                'userEngagementDuration'
            ) THEN EventParameter
            ELSE NULL
        END
    ) AS CustomParameterName,
    MIN(
        CASE
            WHEN EventParameter not in (
                'hostName',
                'pagePath',
                'pageLocation',
                'pageTitle',
                'pageReferrer',
                'customEvent:link_url',
                'userEngagementDuration'
            ) THEN ParameterValue
            ELSE NULL
        END
    ) AS CustomParameterValue,
     to_date(EventTime) AS EventDate
FROM
    silver.all_events AS AE
WHERE
    EventParameter NOT IN ('customEvent:stepname', 'customEvent:result')
    AND PensionPlan NOT IN ('KNOW','CORP')
GROUP BY
    EventIdentifier,
    ClientId,
    Created,
    EventName,
    EventTime,
    PensionPlan,
    MemberIdentifier
"""

INCR_SQL = r"""SELECT
    EventIdentifier,
    ClientId,
    Created,
    EventName,
    EventTime,
    IF(PensionPlan='PSMPP','CMPP',PensionPlan) AS PensionPlan,
    MemberIdentifier,
    MIN(
        CASE
            EventParameter
            WHEN 'hostName' THEN ParameterValue
        END
    ) AS HostName,
    MIN(
        CASE
            EventParameter
            WHEN 'pagePath' THEN ParameterValue
        END
    ) AS PagePath,
    MIN(
        CASE
            EventParameter
            WHEN 'pageLocation' THEN ParameterValue
        END
    ) AS PageLocation,
    MIN(
        CASE
            EventParameter
            WHEN 'pageTitle' THEN ParameterValue
        END
    ) AS PageTitle,
    MIN(
        CASE
            EventParameter
            WHEN 'pageReferrer' THEN ParameterValue
        END
    ) AS PageReferrer,
    MIN(
        CASE
            EventParameter
            WHEN 'userEngagementDuration' THEN ParameterValue
        END
    ) AS UserEngagementDuration,
    MIN(
        CASE
            EventParameter
            WHEN 'customEvent:link_url' THEN ParameterValue
        END
    ) AS LinkUrl,
    MIN(
        CASE
            WHEN EventParameter not in (
                'hostName',
                'pagePath',
                'pageLocation',
                'pageTitle',
                'pageReferrer',
                'customEvent:link_url',
                'userEngagementDuration'
            ) THEN EventParameter
            ELSE NULL
        END
    ) AS CustomParameterName,
    MIN(
        CASE
            WHEN EventParameter not in (
                'hostName',
                'pagePath',
                'pageLocation',
                'pageTitle',
                'pageReferrer',
                'customEvent:link_url',
                'userEngagementDuration'
            ) THEN ParameterValue
            ELSE NULL
        END
    ) AS CustomParameterValue,
     to_date(EventTime) AS EventDate
FROM
    silver.all_events AS AE
WHERE
    EventParameter NOT IN ('customEvent:stepname', 'customEvent:result')  
    AND PensionPlan NOT IN ('KNOW','CORP')
    AND Created > __WM__
GROUP BY
    EventIdentifier,
    ClientId,
    Created,
    EventName,
    EventTime,
    PensionPlan,
    MemberIdentifier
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
