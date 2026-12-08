SELECT
    DISTINCT S.Id AS SessionIdentifier,
    S.ClientId,
    S.MemberId AS MemberIdentifier,
    CASE
        WHEN Length(S.NewOrReturning) = 0 THEN 'Not Logged In'
        ELSE S.NewOrReturning
    END AS SessionType,
    S.PlanCode AS PensionPlan,
    S.CreatedOn AS StartTime,
    S.LandingPagePlusQueryString AS LandingPage,
    to_date(S.CreatedOn) AS StartDate
FROM
    APSPlanAnalytics_Schema.Sessions S