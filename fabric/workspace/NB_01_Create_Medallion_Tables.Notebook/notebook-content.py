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

# Creates the bronze / silver / gold schemas and the Delta tables declared in the Incorta metadata
# (342_schema.xml -> silver + bronze lookups, 341_schema.xml -> gold). Bronze source tables are created by
# NB_10 because Incorta does not carry their column lists. Safe to re-run (IF NOT EXISTS).

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

STATEMENTS = [
    r"""CREATE SCHEMA IF NOT EXISTS bronze
""",
    r"""CREATE SCHEMA IF NOT EXISTS silver
""",
    r"""CREATE SCHEMA IF NOT EXISTS gold
""",
    r"""CREATE TABLE IF NOT EXISTS bronze.ga4_event_steps (
    Event_Name STRING,
    Wizard STRING,
    Step_Name STRING,
    Step_Order STRING,
    Total_Steps STRING
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS bronze.ga4_event_results (
    Event_Name STRING,
    Step_Result_Code STRING,
    Step_Result_Description STRING
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS silver.current_member_details (
    Identifier STRING,
    First_Name STRING COMMENT 'First Name',
    Last_Name STRING COMMENT 'Last Name',
    Pension_Plan STRING COMMENT 'Pension Plan',
    Employer_Number STRING COMMENT 'Employer Number',
    Employee_Number STRING COMMENT 'Employee Number',
    Department_ID STRING COMMENT 'Department Id',
    Current_Plan_Status STRING COMMENT 'Current Plan Status',
    Current_Plan_Sub_Status STRING COMMENT 'Current Plan Sub Status',
    Previous_Plan_Status STRING COMMENT 'Previous Plan Status',
    Gender STRING,
    Current_Age BIGINT COMMENT 'Current Age',
    Birth_Date DATE COMMENT 'Birth Date',
    Marital_Status STRING COMMENT 'Marital Status',
    Age_Group STRING COMMENT 'Age Group',
    Generation STRING,
    Workforce_Group STRING COMMENT 'Workforce Group',
    Total_Service DOUBLE COMMENT 'Total Service',
    Buy_Back_Flag INT COMMENT 'Buy Back Flag',
    Buy_Back_Count INT COMMENT 'Buy Back Count',
    Latest_Employer STRING COMMENT 'Latest Employer',
    Affiliation STRING,
    Employment_Type STRING COMMENT 'Employment Type',
    Employment_Sector STRING COMMENT 'Employment Sector',
    City STRING,
    State_Province_Name STRING COMMENT 'State Province Name',
    Area_Type STRING COMMENT 'Area Type',
    Region STRING,
    Country STRING,
    Zip_Postal_Code STRING COMMENT 'Zip Postal Code',
    Age_Sort BIGINT COMMENT 'Age Sort',
    Generation_Sort BIGINT COMMENT 'Generation Sort',
    Workforce_Group_Sort BIGINT COMMENT 'Workforce Group Sort',
    Valid_Address STRING COMMENT 'Valid Address',
    Suspended_Pensioner STRING COMMENT 'Suspended Pensioner',
    Pensioner_Type STRING COMMENT 'Pensioner Type'
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS silver.all_events (
    EventIdentifier STRING COMMENT 'Event Identifier',
    ClientId STRING COMMENT 'Client ID',
    EventId STRING COMMENT 'Event ID',
    Created TIMESTAMP,
    EventName STRING COMMENT 'Event Name',
    EventTime TIMESTAMP COMMENT 'Event Time',
    PensionPlan STRING COMMENT 'Pension Plan',
    MemberIdentifier STRING COMMENT 'Member Identifier',
    EventParameter STRING COMMENT 'Event Parameter',
    ParameterValue STRING COMMENT 'Parameter Value',
    EventDate DATE COMMENT 'Event Date',
    Modified TIMESTAMP
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS silver.sessions (
    SessionIdentifier STRING COMMENT 'Session Identifier',
    ClientId STRING COMMENT 'Client ID',
    MemberIdentifier STRING COMMENT 'Member Identifier',
    SessionType STRING COMMENT 'Session Type',
    PensionPlan STRING COMMENT 'Pension Plan',
    StartTime TIMESTAMP COMMENT 'Start Time',
    LandingPage STRING COMMENT 'Landing Page',
    StartDate DATE COMMENT 'Start Date'
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS silver.member_details (
    MemberIdentifier STRING COMMENT 'Member Identifier',
    PensionPlan STRING COMMENT 'Pension Plan',
    CreatedOnDate DATE COMMENT 'Created On Date',
    FirstName STRING COMMENT 'First Name',
    LastName STRING COMMENT 'Last Name',
    EmployeeNumber STRING COMMENT 'Employeenumber',
    DepartmentID STRING COMMENT 'Department ID',
    CurrentPlanStatus STRING COMMENT 'Current Plan Status',
    CurrentPlanSubStatus STRING COMMENT 'Current Plan Sub Status',
    PreviousPlanStatus STRING COMMENT 'Previous Plan Status',
    Gender STRING,
    CurrentAge BIGINT COMMENT 'Current Age',
    BirthDate DATE COMMENT 'Birth Date',
    MaritalStatus STRING COMMENT 'Marital Status',
    AgeGroup STRING COMMENT 'Age Group',
    Generation STRING,
    WorkforceGroup STRING COMMENT 'Workforce Group',
    TotalService DOUBLE COMMENT 'Total Service',
    BuybackFlag INT COMMENT 'Buyback Flag',
    BuybackCount INT COMMENT 'Buyback Count',
    LatestEmployer STRING COMMENT 'Latest Employer',
    Affiliation STRING,
    EmploymentType STRING COMMENT 'Employmenttype',
    EmploymentSector STRING COMMENT 'Employmentsector',
    City STRING,
    StateProvince STRING COMMENT 'State Province',
    AreaType STRING COMMENT 'Area Type',
    Region STRING,
    Country STRING,
    ZipPostalCode STRING COMMENT 'Zip Postal Code',
    AgeSort BIGINT COMMENT 'Age Sort',
    GenerationSort BIGINT COMMENT 'Generation Sort',
    WorkforceGroupSort BIGINT COMMENT 'Workforce Group Sort'
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS silver.ypp_events (
    EventIdentifier STRING COMMENT 'Event Identifier',
    ClientId STRING COMMENT 'Client ID',
    Created TIMESTAMP,
    EventName STRING COMMENT 'Event Name',
    EventTime TIMESTAMP COMMENT 'Event Time',
    PensionPlan STRING COMMENT 'Pension Plan',
    MemberIdentifier STRING COMMENT 'Member Identifier',
    StepName STRING COMMENT 'Step Name',
    StepResult STRING COMMENT 'Step Result',
    StepResultDescription STRING COMMENT 'Step Result Description',
    StepOrder BIGINT COMMENT 'Step Order',
    MaximumSteps BIGINT COMMENT 'Maximum Steps',
    EventDate DATE COMMENT 'Event Date'
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS silver.website_events (
    EventIdentifier STRING COMMENT 'Event Identifier',
    ClientId STRING COMMENT 'Client ID',
    Created TIMESTAMP,
    EventName STRING COMMENT 'Event Name',
    EventTime TIMESTAMP COMMENT 'Event Time',
    PensionPlan STRING COMMENT 'Pension Plan',
    MemberIdentifier STRING COMMENT 'Member Identifier',
    HostName STRING COMMENT 'Host Name',
    PagePath STRING COMMENT 'Page Path',
    PageLocation STRING COMMENT 'Page Location',
    PageTitle STRING COMMENT 'Page Title',
    PageReferrer STRING COMMENT 'Page Referrer',
    UserEngagementDuration STRING COMMENT 'User Engagement Duration',
    LinkUrl STRING COMMENT 'Link URL',
    CustomParameterName STRING COMMENT 'Custom Parameter Name',
    CustomParameterValue STRING COMMENT 'Custom Parameter Value',
    EventDate DATE COMMENT 'Event Date'
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS silver.ypp_event_steps (
    Event_Name STRING COMMENT 'Event Name',
    Wizard STRING,
    Step_Name STRING COMMENT 'Step Name',
    Step_Order INT COMMENT 'Step Order',
    Total_Steps INT COMMENT 'Total Steps'
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS silver.ypp_event_results (
    Event_Name STRING COMMENT 'Event Name',
    Step_Result_Code STRING COMMENT 'Step Result Code',
    Step_Result_Description STRING COMMENT 'Step Result Description'
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS gold.member_details (
    MemberIdentifier STRING COMMENT 'Member Identifier',
    FirstName STRING COMMENT 'First Name',
    LastName STRING COMMENT 'Last Name',
    PensionPlan STRING COMMENT 'Pension Plan',
    EmployeeNumber STRING COMMENT 'Employee Number',
    CreatedOnDate DATE COMMENT 'Created On Date',
    DepartmentID STRING COMMENT 'Department ID',
    CurrentPlanStatus STRING COMMENT 'Current Plan Status',
    CurrentPlanSubStatus STRING COMMENT 'Current Plan Substatus',
    PreviousPlanStatus STRING COMMENT 'Previous Plan Status',
    Gender STRING,
    CurrentAge BIGINT COMMENT 'Current Age',
    BirthDate DATE COMMENT 'Birth Date',
    MaritalStatus STRING COMMENT 'Marital Status',
    AgeGroup STRING COMMENT 'Age Group',
    Generation STRING,
    WorkforceGroup STRING COMMENT 'Workforce Group',
    TotalService DOUBLE COMMENT 'Total Service',
    BuybackFlag INT COMMENT 'Buyback Flag',
    BuybackCount BIGINT COMMENT 'Buyback Count',
    LatestEmployer STRING COMMENT 'Latest Employer',
    Affiliation STRING,
    EmploymentType STRING COMMENT 'Employment Type',
    EmploymentSector STRING COMMENT 'Employment Sector',
    City STRING,
    StateProvince STRING COMMENT 'State Province',
    AreaType STRING COMMENT 'Area Type',
    Region STRING,
    Country STRING,
    ZipPostalCode STRING COMMENT 'Zip Postal Code',
    AgeSort BIGINT COMMENT 'Age Sort',
    GenerationSort BIGINT COMMENT 'Generation Sort',
    WorkforceGroupSort BIGINT COMMENT 'Workforce Group Sort'
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS gold.sessions (
    SessionIdentifier STRING COMMENT 'Session Identifier',
    MemberIdentifier STRING COMMENT 'Member Identifier',
    SessionType STRING COMMENT 'Session Type',
    PensionPlan STRING COMMENT 'Pension Plan',
    StartTime TIMESTAMP COMMENT 'Start Time',
    LandingPageName STRING COMMENT 'Landing Page Name'
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS gold.ypp_events (
    EventIdentifier STRING COMMENT 'Event Identifier',
    EventName STRING COMMENT 'Event Name',
    EventTime TIMESTAMP COMMENT 'Event Time',
    PensionPlan STRING COMMENT 'Pension Plan',
    MemberIdentifier STRING COMMENT 'Member Identifier',
    StepName STRING COMMENT 'Step Name',
    StepResult STRING COMMENT 'Step Result Code',
    StepResultDescription STRING COMMENT 'Step Result Description',
    StepOrder BIGINT COMMENT 'Step Order',
    MaximumSteps BIGINT COMMENT 'Maximum Steps'
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS gold.website_events (
    EventIdentifier STRING COMMENT 'Event Identifier',
    EventName STRING COMMENT 'Event Name',
    EventTime TIMESTAMP COMMENT 'Event Time',
    PensionPlan STRING COMMENT 'Pension Plan',
    MemberIdentifier STRING COMMENT 'Member Identifier',
    HostName STRING COMMENT 'Host  Name',
    PagePath STRING COMMENT 'Page Path',
    PageLocation STRING COMMENT 'Page Location',
    PageTitle STRING COMMENT 'Page Title',
    PageName STRING COMMENT 'Page Name',
    PageReferrer STRING COMMENT 'Page Referrer',
    LinkUrl STRING COMMENT 'Link URL',
    SearchTerm STRING COMMENT 'Search Term',
    FileName STRING COMMENT 'File Name',
    VideoName STRING COMMENT 'Video Name',
    UserEngagementDuration STRING COMMENT 'User Engagement Duration',
    CustomParameterName STRING COMMENT 'Custom Parameter Name',
    CustomParameterValue STRING COMMENT 'Custom Parameter Value'
) USING DELTA
""",
    r"""CREATE TABLE IF NOT EXISTS gold.all_events (
    EventIdentifier STRING COMMENT 'Event Identifier',
    EventName STRING COMMENT 'Event Name',
    EventTime TIMESTAMP COMMENT 'Event Time',
    PensionPlan STRING COMMENT 'Pension Plan',
    MemberIdentifier STRING COMMENT 'Member Identifier',
    EventParameter STRING COMMENT 'Event Parameter',
    ParameterValue STRING COMMENT 'Parameter Value'
) USING DELTA
""",
]

for s in STATEMENTS:
    print(s.splitlines()[0])
    spark.sql(s)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
