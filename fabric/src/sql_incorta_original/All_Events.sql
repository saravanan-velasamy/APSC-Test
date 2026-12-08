SELECT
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
    APSPlanAnalytics_Schema.Events E
    LEFT JOIN APSPlanAnalytics_Schema.EventParameters EP ON E.Id = EP.EventId
    WHERE E.Name <> 'EmployerLogin' AND upper(EP.Value) NOT LIKE '%/PAGE/EMPLOYER-HUB%'
    AND upper(EP.Value) NOT LIKE '%/PAGE/ER-%'