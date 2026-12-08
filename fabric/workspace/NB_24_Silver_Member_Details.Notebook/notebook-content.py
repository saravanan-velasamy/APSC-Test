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

# Silver: Incorta transformer Digital_Experience_Analytics_Schema.Member_Details (Spark SQL, same logic;
# source tables now read from bronze.*, other transformed tables from silver.*)
TARGET = "silver.member_details"
WM_COL = "CreatedOnDate"
RELOAD_FROM_WM = True
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

FULL_SQL = r"""WITH CreatedOnDates AS (
    SELECT
        DISTINCT MemberId AS MemberIdentifier,
        PlanCode as PensionPlan,
        to_date(OccurredOn) as CreatedOnDate
    FROM
        bronze.apsplananalytics_events
    where
        MemberId is NOT NULL
    UNION
    SELECT
        DISTINCT MemberId AS MemberIdentifier,
        PlanCode AS PensionPlan,
        to_date(CreatedOn) as CreatedOnDate
    FROM
        bronze.apsplananalytics_sessions
    where
        MemberId is NOT NULL
)
SELECT
    DISTINCT IPC.MemberIdentifier,
    IPC.PensionPlan,
    IPC.CreatedOnDate,
    EXP.First_Name AS FirstName,
    EXP.Last_Name AS LastName,
    EXP.Employee_Number AS EmployeeNumber,
    EXP.Department_ID AS DepartmentID,
    EXP.Current_Plan_Status AS CurrentPlanStatus,
    EXP.Current_Plan_Sub_Status AS CurrentPlanSubStatus,
    EXP.Previous_Plan_Status AS PreviousPlanStatus,
    EXP.Gender,
    EXP.Current_Age AS CurrentAge,
    EXP.Birth_Date AS BirthDate,
    EXP.Marital_Status AS MaritalStatus,
    EXP.Age_Group AS AgeGroup,
    EXP.Generation,
    EXP.Workforce_Group AS WorkforceGroup,
    EXP.Total_Service AS TotalService,
    int(EXP.Buy_Back_Flag) AS BuybackFlag,
    int(EXP.Buy_Back_Count) AS BuybackCount,
    EXP.Latest_Employer AS LatestEmployer,
    EXP.Affiliation,
    EXP.Employment_Type AS EmploymentType,
    EXP.Employment_Sector AS EmploymentSector,
    EXP.City,
    EXP.State_Province_Name AS StateProvince,
    EXP.Area_Type AS AreaType,
    EXP.Region,
    EXP.Country,
    EXP.Zip_Postal_Code AS ZipPostalCode,
    EXP.Age_Sort AS AgeSort,
    EXP.Generation_Sort AS GenerationSort,
    EXP.Workforce_Group_Sort AS WorkforceGroupSort
FROM
    CreatedOnDates IPC
    LEFT JOIN silver.current_member_details EXP ON IPC.MemberIdentifier = EXP.Identifier
    AND IPC.PensionPlan = EXP.Pension_Plan
"""

INCR_SQL = r"""WITH CreatedOnDates AS (
    SELECT
        DISTINCT MemberId AS MemberIdentifier,
        PlanCode as PensionPlan,
        to_date(OccurredOn) as CreatedOnDate
    FROM
        bronze.apsplananalytics_events
    where
        MemberId is NOT NULL
    UNION
    SELECT
        DISTINCT MemberId AS MemberIdentifier,
        PlanCode AS PensionPlan,
        to_date(CreatedOn) as CreatedOnDate
    FROM
        bronze.apsplananalytics_sessions
    where
        MemberId is NOT NULL
)
SELECT
    DISTINCT IPC.MemberIdentifier,
    IPC.PensionPlan,
    IPC.CreatedOnDate,
    EXP.First_Name AS FirstName,
    EXP.Last_Name AS LastName,
    EXP.Employee_Number AS EmployeeNumber,
    EXP.Department_ID AS DepartmentID,
    EXP.Current_Plan_Status AS CurrentPlanStatus,
    EXP.Current_Plan_Sub_Status AS CurrentPlanSubStatus,
    EXP.Previous_Plan_Status AS PreviousPlanStatus,
    EXP.Gender,
    EXP.Current_Age AS CurrentAge,
    EXP.Birth_Date AS BirthDate,
    EXP.Marital_Status AS MaritalStatus,
    EXP.Age_Group AS AgeGroup,
    EXP.Generation,
    EXP.Workforce_Group AS WorkforceGroup,
    EXP.Total_Service AS TotalService,
    int(EXP.Buy_Back_Flag) AS BuybackFlag,
    int(EXP.Buy_Back_Count) AS BuybackCount,
    EXP.Latest_Employer AS LatestEmployer,
    EXP.Affiliation,
    EXP.Employment_Type AS EmploymentType,
    EXP.Employment_Sector AS EmploymentSector,
    EXP.City,
    EXP.State_Province_Name AS StateProvince,
    EXP.Area_Type AS AreaType,
    EXP.Region,
    EXP.Country,
    EXP.Zip_Postal_Code AS ZipPostalCode,
    EXP.Age_Sort AS AgeSort,
    EXP.Generation_Sort AS GenerationSort,
    EXP.Workforce_Group_Sort AS WorkforceGroupSort
FROM
    CreatedOnDates IPC
    LEFT JOIN silver.current_member_details EXP ON IPC.MemberIdentifier = EXP.Identifier
    AND IPC.PensionPlan = EXP.Pension_Plan
WHERE
    IPC.CreatedOnDate >= __WM__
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
