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

# Gold: business views of Incorta schema APS_Digital_Experience_Analytics (341_schema.xml), materialised as
# Delta tables so the SQL endpoint / Direct Lake can read them. Formula columns translated to Spark SQL.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

VIEWS = {
    'Member_Details': r"""SELECT
    MemberIdentifier AS MemberIdentifier,
    FirstName AS FirstName,
    LastName AS LastName,
    PensionPlan AS PensionPlan,
    EmployeeNumber AS EmployeeNumber,
    CreatedOnDate AS CreatedOnDate,
    DepartmentID AS DepartmentID,
    coalesce(CurrentPlanStatus, 'Not Logged In') AS CurrentPlanStatus,
    CurrentPlanSubStatus AS CurrentPlanSubStatus,
    PreviousPlanStatus AS PreviousPlanStatus,
    Gender AS Gender,
    CurrentAge AS CurrentAge,
    BirthDate AS BirthDate,
    MaritalStatus AS MaritalStatus,
    AgeGroup AS AgeGroup,
    Generation AS Generation,
    WorkforceGroup AS WorkforceGroup,
    TotalService AS TotalService,
    BuybackFlag AS BuybackFlag,
    BuybackCount AS BuybackCount,
    LatestEmployer AS LatestEmployer,
    Affiliation AS Affiliation,
    EmploymentType AS EmploymentType,
    EmploymentSector AS EmploymentSector,
    City AS City,
    StateProvince AS StateProvince,
    AreaType AS AreaType,
    Region AS Region,
    Country AS Country,
    ZipPostalCode AS ZipPostalCode,
    AgeSort AS AgeSort,
    GenerationSort AS GenerationSort,
    WorkforceGroupSort AS WorkforceGroupSort
FROM silver.member_details
""",
    'Sessions': r"""SELECT
    SessionIdentifier AS SessionIdentifier,
    MemberIdentifier AS MemberIdentifier,
    SessionType AS SessionType,
    PensionPlan AS PensionPlan,
    StartTime AS StartTime,
    CASE
      WHEN instr(LandingPage, 'whats-new') > 0 THEN 'whats-new'
      WHEN instr(LandingPage, 'a-pension-for-life') > 0 THEN 'a-pension-for-life/review'
      WHEN instr(LandingPage, '500?f5') > 0 THEN '500?f5'
      WHEN instr(LandingPage, 'income-taxes') > 0 THEN 'income-taxes'
      WHEN instr(LandingPage, 'the-basics') > 0 THEN 'the-basics'
      WHEN instr(LandingPage, 'cost-of-living-increases') > 0 THEN 'cost-of-living-increases'
      WHEN instr(LandingPage, 'contribution-rates-and-funding') > 0 THEN 'contribution-rates-and-funding'
      WHEN instr(LandingPage, 'member-education') > 0 THEN 'member-education'
      WHEN instr(LandingPage, 'when-can-i-retire') > 0 THEN 'when-can-i-retire'
      WHEN instr(LandingPage, 'pension-options') > 0 THEN 'pension-options'
      WHEN instr(LandingPage, 'ethics') > 0 THEN 'ethics'
      WHEN instr(LandingPage, 'will-the-amount-of-my-pension-change') > 0 THEN 'will-the-amount-of-my-pension-change'
      WHEN instr(LandingPage, 'our-people') > 0 THEN 'our-people'
      WHEN instr(LandingPage, 'shortened-life-expectancy') > 0 THEN 'shortened-life-expectancy'
      WHEN instr(LandingPage, 'myths') > 0 THEN 'myths'
      WHEN instr(LandingPage, 'how-can-i-pay-for-my-buyback') > 0 THEN 'how-can-i-pay-for-my-buyback'
      WHEN instr(LandingPage, 'retirement-planning') > 0 THEN 'retirement-planning'
      WHEN instr(LandingPage, 'buying-prior-service') > 0 THEN 'buying-prior-service'
      WHEN instr(LandingPage, 'annual-reports') > 0 THEN 'annual-reports'
      WHEN instr(LandingPage, 'stable-and-secure-income') > 0 THEN 'stable-and-secure-income'
      WHEN instr(LandingPage, 'how-is-my-pension-calculated') > 0 THEN 'how-is-my-pension-calculated'
      WHEN instr(LandingPage, 'under-age-55') > 0 THEN 'under-age-55'
      WHEN instr(LandingPage, 'getting-started-with-lapp') > 0 THEN 'getting-started-with-lapp'
      WHEN instr(LandingPage, 'funding-investment') > 0 THEN 'funding-investment'
      WHEN instr(LandingPage, 'are-you-working-part-time') > 0 THEN 'are-you-working-part-time'
      WHEN instr(LandingPage, 'two-years-of-membership') > 0 THEN 'two-years-of-membership'
      WHEN instr(LandingPage, 'active-members-not-included') > 0 THEN 'active-members-not-included-in-data'
      WHEN instr(LandingPage, 'our-vision') > 0 THEN 'our-vision'
      WHEN instr(LandingPage, 'pension-benefits-explained') > 0 THEN 'pension-benefits-explained'
      WHEN instr(LandingPage, 'newsfeed') > 0 THEN 'newsfeed'
      WHEN instr(LandingPage, 'the-value-of-being-vested') > 0 THEN 'the-value-of-being-vested'
      WHEN instr(LandingPage, 'your-pension-is-secure') > 0 THEN 'your-pension-is-secure'
      WHEN instr(LandingPage, 'explaining-the-discount-rate') > 0 THEN 'explaining-the-discount-rate'
      WHEN instr(LandingPage, 'right-of-recourse') > 0 THEN 'right-of-recourse/review'
      WHEN instr(LandingPage, 'er-news') > 0 THEN 'er-news/review'
      WHEN instr(LandingPage, 'death-before-retirement') > 0 THEN 'death-before-retirement/review'
      WHEN instr(LandingPage, 'lapp-home') > 0 THEN 'lapp-home/review'
      WHEN instr(LandingPage, 'our-partners') > 0 THEN 'our-partners'
      WHEN instr(LandingPage, 'information-sessions') > 0 THEN 'information-sessions'
      WHEN instr(LandingPage, 'predictable-income') > 0 THEN 'predictable-income'
      WHEN instr(LandingPage, 'serving-our-members') > 0 THEN 'serving-our-members'
      WHEN instr(LandingPage, 'pension-benefit-administration-services') > 0 THEN 'pension-benefit-administration-services'
      WHEN instr(LandingPage, 'people-in-your-life') > 0 THEN 'people-in-your-life'
      WHEN instr(LandingPage, 'error') > 0 THEN 'error'
      WHEN substring(LandingPage, 1, 5) = '/page' THEN substring(LandingPage, 7)  -- Incorta substring(x,6) is 0-based
      ELSE LandingPage
    END AS LandingPageName
FROM silver.sessions
""",
    'YPP_Events': r"""SELECT
    EventIdentifier AS EventIdentifier,
    EventName AS EventName,
    EventTime AS EventTime,
    PensionPlan AS PensionPlan,
    MemberIdentifier AS MemberIdentifier,
    StepName AS StepName,
    StepResult AS StepResult,
    StepResultDescription AS StepResultDescription,
    StepOrder AS StepOrder,
    MaximumSteps AS MaximumSteps
FROM silver.ypp_events
""",
    'Website_Events': r"""SELECT
    EventIdentifier AS EventIdentifier,
    EventName AS EventName,
    EventTime AS EventTime,
    PensionPlan AS PensionPlan,
    MemberIdentifier AS MemberIdentifier,
    HostName AS HostName,
    PagePath AS PagePath,
    coalesce(PageLocation, concat(HostName, ' ', PagePath)) AS PageLocation,
    PageTitle AS PageTitle,
    substring(PageTitle, 1, instr(PageTitle, ' -') - 1) AS PageName,
    PageReferrer AS PageReferrer,
    LinkUrl AS LinkUrl,
    CASE WHEN lower(CustomParameterValue) LIKE '%tax slips%' THEN 'tax slip' ELSE lower(CustomParameterValue) END AS SearchTerm,
    CASE WHEN startswith(LinkUrl, 'https:') THEN regexp_extract(LinkUrl, '[^/]*$', 0)
      WHEN endswith(LinkUrl, '/false') THEN substring_index(LinkUrl, '/', 1)
      ELSE LinkUrl END AS FileName,
    CASE WHEN regexp_extract(LinkUrl, '[^/]*$', 0) LIKE '%404738528%' THEN 'Myth Busters: Neighbours'
      WHEN regexp_extract(LinkUrl, '[^/]*$', 0) LIKE '%735858703%' THEN 'LAPP 60th Anniversary Video'
      WHEN regexp_extract(LinkUrl, '[^/]*$', 0) LIKE '%775858675%' THEN 'LAPP ER Hub Overview'
      WHEN regexp_extract(LinkUrl, '[^/]*$', 0) LIKE '%335464699%' THEN 'Your LAPP Pension: A Piece of the Puzzle'
      WHEN regexp_extract(LinkUrl, '[^/]*$', 0) LIKE '%499713081%' THEN 'Myth Busters: Water Cooler Talk'
      ELSE 'Other' END AS VideoName,
    UserEngagementDuration AS UserEngagementDuration,
    CustomParameterName AS CustomParameterName,
    CustomParameterValue AS CustomParameterValue
FROM silver.website_events
""",
    'All_Events': r"""SELECT
    EventIdentifier AS EventIdentifier,
    EventName AS EventName,
    EventTime AS EventTime,
    PensionPlan AS PensionPlan,
    MemberIdentifier AS MemberIdentifier,
    EventParameter AS EventParameter,
    ParameterValue AS ParameterValue
FROM silver.all_events
""",
}

for n, select_sql in VIEWS.items():
    t = 'gold.' + n.lower()
    print('building', t)
    spark.sql(f'CREATE OR REPLACE TABLE {t} USING DELTA AS ' + select_sql)
    print(t, spark.table(t).count(), 'rows')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
