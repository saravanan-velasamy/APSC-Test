SELECT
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
    Digital_Experience_Analytics_Schema.All_Events AS AE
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