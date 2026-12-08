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

# Silver: Incorta transformer Digital_Experience_Analytics_Schema.Current_Member_Details (Spark SQL, same logic;
# source tables now read from bronze.*, other transformed tables from silver.*)
TARGET = "silver.current_member_details"
WM_COL = "Identifier"
RELOAD_FROM_WM = False
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

FULL_SQL = r"""WITH PlanMembers AS (
    SELECT
        m.MEM_PersonID,
        m.MEM_Identifier AS Member_Identifier,
        m.MEM_First_Name AS First_Name,
        m.MEM_Last_Name AS Last_Name,
        ms.PLNMEM_Pension_Plan AS Pension_Plan,
        ms.PLNMEM_Current_Status AS Current_Plan_Status,
        ms.PLNMEM_Current_Sub_Status AS Current_Plan_Substatus,
        ms.PLNMEM_Previous_Status AS Previous_Plan_Status,
        m.MEM_Gender AS Gender,
        m.MEM_Current_Age AS Current_Age,
        m.MEM_Birth_Date AS Birth_Date,
        m.MEM_Marital_Status AS Marital_Status,
        ms.PLNMEM_MembershipID AS MembershipID
    FROM
        bronze.consolidated_members m
        JOIN bronze.arieldb_memberships ms ON m.MEM_PersonID = ms.PLNMEM_PersonID
    WHERE
        ms.PLNMEM_Current_Plan_Membership = 'Yes'
        AND MS.PLNMEM_MembershipID NOT IN (
            SELECT
                EIERR_MembershipID
            FROM
                bronze.arieldb_enrolmentsinerror
        )
        AND MS.PLNMEM_Current_Sub_Status NOT IN ('Alternate payee') -- pensioner in pay *****
        AND ms.PLNMEM_Pension_Plan IN ('PSPP', 'LAPP', 'MEPP', 'SFPP', 'PJPP')
),
PensionersInPay AS (
    -- Pensioners in Pay (including SUSPENDED PENSIONERS)
    SELECT
        DISTINCT IF(
            PENALW_Recipient_Type = 'Participant',
            p.PENALW_PersonID,
            NULL
        ) AS PersonID,
        p.PENALW_SpouseID AS SpouseID,
        p.PENALW_BeneficiaryID AS BeneficiaryID,
        p.PENALW_Recipient_Identifier AS CRMID,
        p.PENALW_Base_Pension_Plan AS PensionPlan,
        p.PENALW_Membership_ID AS MembershipID,
        CASE
            WHEN p.PENALW_Recipient_Type = 'Participant' THEN 'Member as Pensioner'
            WHEN p.PENALW_Recipient_Type = 'Spouse'
            AND P.PENALW_Relationship_Breakdown_Flag = 'Yes' THEN 'Separated Spouse'
            WHEN p.PENALW_Recipient_Type = 'Spouse'
            AND P.PENALW_Relationship_Breakdown_Flag = 'No' THEN 'Surviving Spouse'
            ELSE p.PENALW_Recipient_Type
        END AS PersonType,
        p.PENALW_Active_Flag,
        IF(
            p.PENALW_Recipient_Type = 'Participant',
            'Yes',
            'No'
        ) AS ParticipantFlag,
        'No' AS SuspendedPensioner,
        ms.PLNMEM_MEM_Identifier AS Member_Identifier
    FROM
        bronze.arieldb_pensionallowances p
        JOIN bronze.arieldb_memberships ms ON p.PENALW_Membership_ID = ms.PLNMEM_MembershipID
    WHERE
        p.PENALW_Active_Flag = 'Yes'
        AND ms.PLNMEM_Current_Status = 'Pensioner'
        AND PENALW_Allowance_Name LIKE '%Base%'
        AND PENALW_Allowance_Name NOT LIKE '%Temporary%'
        AND PENALW_Allowance_Name NOT LIKE '%Offset%'
        AND PENALW_Pension_Plan IN ('PSPP', 'LAPP', 'MEPP', 'SFPP', 'PJPP')
),
CurrentAllowance AS (
    SELECT
        p.PENALW_Recipient_Identifier,
        p.PENALW_Base_Pension_Plan,
        P.PENALW_Membership_ID,
        P.PENALW_Recipient_Type,
        MAX(P.ODSID_ArielDB_PensionAllowances) AS MaxAllowanceID
    FROM
        bronze.arieldb_pensionallowances P
    WHERE
        P.PENALW_Recipient_Type NOT IN ('Not payable')
        AND P.PENALW_Start_Date <= current_date()
        AND P.PENALW_Active_Flag = 'No'
        AND p.PENALW_Allowance_Name LIKE '%Base%'
        AND p.PENALW_Allowance_Name NOT LIKE '%Temporary%'
        AND p.PENALW_Allowance_Name NOT LIKE '%Offset%'
        AND PENALW_Pension_Plan IN ('PSPP', 'LAPP', 'MEPP', 'SFPP', 'PJPP')
    GROUP BY
        P.PENALW_Recipient_Identifier,
        p.PENALW_Base_Pension_Plan,
        P.PENALW_Membership_ID,
        P.PENALW_Recipient_Type
),
SuspendedPensioners AS (
    -- Suspended Pensioners - Allowance Active Flag = NO
    SELECT
        DISTINCT IF(
            p.PENALW_Recipient_Type = 'Participant',
            p.PENALW_PersonID,
            NULL
        ) AS PersonID,
        p.PENALW_SpouseID AS SpouseID,
        p.PENALW_BeneficiaryID AS BeneficiaryID,
        p.PENALW_Recipient_Identifier AS CRMID,
        p.PENALW_Base_Pension_Plan AS PensionPlan,
        p.PENALW_Membership_ID AS MembershipID,
        CASE
            WHEN p.PENALW_Recipient_Type = 'Participant' THEN 'Member as Pensioner'
            WHEN p.PENALW_Recipient_Type = 'Spouse'
            AND p.PENALW_Relationship_Breakdown_Flag = 'Yes' THEN 'Separated Spouse'
            WHEN p.PENALW_Recipient_Type = 'Spouse'
            AND p.PENALW_Relationship_Breakdown_Flag = 'No' THEN 'Surviving Spouse'
            ELSE p.PENALW_Recipient_Type
        END AS PersonType,
        p.PENALW_Active_Flag,
        IF(
            p.PENALW_Recipient_Type = 'Participant',
            'Yes',
            'No'
        ) AS ParticipantFlag,
        'Yes' AS SuspendedPensioner,
        MS.PLNMEM_MEM_Identifier AS Member_Identifier
    FROM
        bronze.arieldb_pensionallowances p
        JOIN bronze.arieldb_memberships ms ON p.PENALW_Membership_ID = ms.PLNMEM_MembershipID
        JOIN bronze.consolidated_members m ON ms.PLNMEM_PersonID = m.MEM_PersonID
        JOIN CurrentAllowance c ON c.MaxAllowanceID = p.ODSID_ArielDB_PensionAllowances
    WHERE
        ms.PLNMEM_Current_Status = 'Pensioner'
        AND P.PENALW_Active_Flag = 'No'
        AND PENALW_Allowance_Name LIKE '%Base%'
        AND PENALW_Allowance_Name NOT LIKE '%Temporary%'
        AND PENALW_Allowance_Name NOT LIKE '%Offset%'
        AND p.PENALW_Start_Date <= current_date()
        AND p.PENALW_Recipient_Type NOT IN ('Not payable')
        AND p.PENALW_Membership_ID NOT IN (
            SELECT
                MembershipID
            FROM
                PensionersInPay pip
            WHERE
                p.PENALW_Membership_ID = pip.MembershipID
        )
        AND PENALW_Pension_Plan IN ('PSPP', 'LAPP', 'MEPP', 'SFPP', 'PJPP')
),
AllPensionersInPay AS (
    SELECT
        *
    FROM
        SuspendedPensioners
    UNION
    SELECT
        *
    FROM
        PensionersInPay
),
Employments AS (
    SELECT
        *
    FROM
        (
            SELECT
                E.EMPLY_MEM_Identifier,
                E.EMPLY_PersonID,
                E.EMPLY_MembershipID,
                E.EMPLY_Pension_Plan,
                E.EMPLY_EmploymentID,
                E.EMPLY_Employee_Number,
                E.EMPLY_Employer_Number,
                E.EMPLY_Employer_Name,
                E.EMPLY_Department_ID,
                E.EMPLY_Affiliation,
                CASE
                    WHEN E.EMPLY_Employment_Type = 'Regular' THEN 'Full Time'
                    WHEN E.EMPLY_Employment_Type = 'Part time' THEN 'Part Time'
                    ELSE NULL
                END AS EMPLY_Employment_Type,
                ES.ER_Employer_Sector AS Employment_Sector,
                E.EMPLY_Last_Annual_Data_Update_Date,
                E.EMPLY_Date_of_Hire,
                ROW_NUMBER() OVER(
                    PARTITION BY E.EMPLY_PersonID,
                    E.EMPLY_Pension_Plan
                    ORDER BY
                        IFNULL(
                            E.EMPLY_Termination_Date,
                            '29990101'
                        ) DESC,
                        E.EMPLY_Date_of_Hire DESC
                ) AS RowNum
            FROM
                PlanMembers M
                LEFT JOIN bronze.arieldb_employments E ON M.MembershipID = E.EMPLY_MembershipID
                LEFT JOIN bronze.arieldb_employers ES ON E.EMPLY_Employer_Number = ES.ER_Employer_Number
            WHERE
                E.EMPLY_MembershipID NOT IN (
                    SELECT
                        EIERR_MembershipID
                    FROM
                        bronze.arieldb_enrolmentsinerror
                )
        ) ES
    WHERE
        ES.RowNum = 1
),
TotalService AS (
    SELECT
        SRVTXN_PersonID,
        SRVTXN_Pension_Plan,
        SUM(s.SRVTXN_Service_Amount) TotalService
    FROM
        bronze.arieldb_vw_servicetransactions s
    WHERE
        s.SRVTXN_Pension_Plan IN ('PSPP', 'LAPP', 'MEPP', 'SFPP', 'PJPP')
    GROUP BY
        SRVTXN_PersonID,
        SRVTXN_Pension_Plan
),
Buybacks AS (
    SELECT
        BBCNT_PersonID,
        BBCNT_MEM_IdentIFier,
        BBCNT_Pension_Plan,
        COUNT(B.BBCNT_BuybackContractID) AS BB_Count
    FROM
        bronze.arieldb_buybackcontracts B
    WHERE
        B.BBCNT_MEM_IdentIFier IS NOT NULL
        AND B.BBCNT_Reason_Code NOT LIKE '%ER%'
        AND B.BBCNT_Contract_Status IN('Acquired')
        AND B.BBCNT_Pension_Plan IN ('PSPP', 'LAPP', 'MEPP', 'SFPP', 'PJPP')
    GROUP BY
        BBCNT_PersonID,
        BBCNT_MEM_IdentIFier,
        BBCNT_Pension_Plan
),
EnrichedAddress AS (
    SELECT
        Distinct sim.Identifier as sim_identifier,
        sim.Mailing_Zip_Postal_Code,
        en.Country,
        en.Zip_Postal_Code,
        en.Place_Name,
        en.City,
        en.State_Province_Name,
        en.State_Province_Code,
        en.Area_Type,
        en.Region,
        en.Geocode
    FROM
        bronze.simplified_contactinfo sim
        LEFT JOIN bronze.enrichment_mv_postal_zip_code en on upper(
            substring(trim(sim.Mailing_Zip_Postal_Code), 1, 3)
        ) = en.Zip_Postal_Code
),
Members AS (
    SELECT
        m.Member_Identifier AS Identifier,
        m.First_Name,
        m.Last_Name,
        Pension_Plan,
        e.EMPLY_Employer_Number AS Employer_Number,
        e.EMPLY_Employee_Number AS Employee_Number,
        e.EMPLY_Department_ID AS Department_ID,
        m.Current_Plan_Status,
        m.Current_Plan_Substatus AS Current_Plan_Sub_Status,
        m.Previous_Plan_Status,
        m.Gender,
        m.Current_Age,
        m.Birth_Date,
        m.Marital_Status,
        sca.Age_Range_Long as Age_Group,
        scl.Generations AS Generation,
        wfg.Work_Force_Label AS Workforce_Group,
        s.TotalService AS Total_Service,
        IF(ISNULL(bb.BBCNT_MEM_IdentIFier), 0, 1) AS Buy_Back_Flag,
        bb.BB_Count AS Buy_Back_Count,
        e.EMPLY_Employer_Number AS Latest_Employer,
        e.EMPLY_Affiliation AS Affiliation,
        e.EMPLY_Employment_Type AS Employment_Type,
        e.Employment_Sector AS Employment_Sector,
        c.Residential_City AS City,
        c.Residential_State_Province AS State_Province_Name,
        adr.Area_Type,
        adr.Region,
        c.Residential_Country_Region AS Country,
        c.Residential_Zip_Postal_Code AS Zip_Postal_Code,
        sca.Range_Type AS Age_Sort,
        scl.Gen_Type_Id AS Generation_Sort,
        wfg.Age_Sort AS Workforce_Group_Sort,
        c.Residential_Valid_Address AS Valid_Address,
        p.SuspendedPensioner AS Suspended_Pensioner,
        IFNULL(p.PersonType, 'Member') AS Pensioner_Type
    FROM
        PlanMembers m
        LEFT JOIN Employments e ON m.MembershipID = e.EMPLY_MembershipID
        LEFT JOIN TotalService s ON e.EMPLY_PersonID = s.SRVTXN_PersonID
        AND e.EMPLY_Pension_Plan = s.SRVTXN_Pension_Plan
        LEFT JOIN bronze.simplified_contactinfo c ON m.Member_Identifier = c.Identifier
        LEFT JOIN Buybacks bb ON e.EMPLY_PersonID = bb.BBCNT_PersonID
        AND m.Pension_Plan = bb.BBCNT_Pension_Plan
        LEFT JOIN AllPensionersInPay p ON m.MembershipID = p.MembershipID
        AND P.ParticipantFlag = 'Yes'
        LEFT JOIN bronze.enrichment_stats_canada_gen_labels scl ON YEAR(m.Birth_Date) >= scl.Min_Year_Born
        AND YEAR(m.Birth_Date) <= scl.Max_Year_Born
        LEFT JOIN bronze.enrichment_workforce_age_group wfg ON m.Current_Age >= wfg.Min_Age
        AND m.Current_Age <= wfg.Max_Age
        LEFT JOIN bronze.enrichment_stats_canada_age_groups sca ON m.Current_Age >= sca.Min_Age
        AND m.Current_Age <= sca.Max_Age
        LEFT JOIN EnrichedAddress adr ON m.Member_Identifier = adr.sim_identifier
    WHERE
        m.Pension_Plan IN ('PSPP', 'LAPP', 'MEPP', 'SFPP', 'PJPP')
),
NonMembers AS (
    SELECT
        DISTINCT p.CRMID AS Identifier,
        c.First_Name AS First_Name,
        c.Last_Name AS Last_Name,
        p.PensionPlan AS Pension_Plan,
        string(null) AS Employer_Number,
        string(null) AS Employee_Number,
        string(null) AS Department_ID,
        string(null) AS Current_Plan_Status,
        string(null) AS Current_Plan_Sub_Status,
        string(null) AS Previous_Plan_Status,
        c.Gender,
        c.Current_Age AS Current_Age,
        c.Birth_Date AS Birth_Date,
        c.Marital_Status AS Marital_Status,
        sca.Age_Range_Long as Age_Group,
        scl.Generations AS Generation,
        wfg.Work_Force_Label AS Workforce_Group,
        CAST(null AS DOUBLE) AS Total_Service,
        int(null) AS Buy_Back_Flag,
        int(null) AS Buy_Back_Count,
        int(null) AS Latest_Employer,
        string(null) AS Affiliation,
        string(null) AS Employment_Type,
        string(null) AS Employment_Sector,
        c.Residential_City AS City,
        c.Residential_State_Province AS State_Province_Name,
        adr.Area_Type,
        adr.Region,
        c.Residential_Country_Region AS Country,
        c.Residential_Zip_Postal_Code AS Zip_Postal_Code,
        sca.Range_Type AS Age_Sort,
        scl.Gen_Type_Id AS Generation_Sort,
        wfg.Age_Sort AS Workforce_Group_Sort,
        c.Residential_Valid_Address AS Valid_Address,
        p.SuspendedPensioner AS Suspended_Pensioner,
        p.PersonType AS Person_Type
    FROM
        AllPensionersInPay p
        JOIN bronze.simplified_contactinfo c ON p.CRMID = c.Identifier
        LEFT JOIN bronze.enrichment_stats_canada_gen_labels scl ON YEAR(c.Birth_Date) >= scl.Min_Year_Born
        AND YEAR(c.Birth_Date) <= scl.Max_Year_Born
        LEFT JOIN bronze.enrichment_workforce_age_group wfg ON c.Current_Age >= wfg.Min_Age
        AND c.Current_Age <= wfg.Max_Age
        LEFT JOIN bronze.enrichment_stats_canada_age_groups sca ON c.Current_Age >= sca.Min_Age
        AND c.Current_Age <= sca.Max_Age
        LEFT JOIN EnrichedAddress adr ON c.Identifier = adr.sim_identifier
    WHERE
        ParticipantFlag = 'No'
        AND p.PensionPlan IN ('PSPP', 'LAPP', 'MEPP', 'SFPP', 'PJPP')
        AND NOT EXISTS (
            SELECT
                mr.Identifier
            FROM
                Members mr
            WHERE
                p.CRMID = mr.Identifier
                AND mr.Pension_Plan = p.PensionPlan
        )
)
SELECT
    *
FROM
    Members
UNION
SELECT
    *
FROM
    NonMembers
"""

INCR_SQL = None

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
