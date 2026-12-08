WITH AllEvents AS (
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
        Digital_Experience_Analytics_Schema.All_Events AS AE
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
    LEFT JOIN Digital_Experience_Analytics_Schema.YPP_Event_Steps es ON ae.EventName = es.Event_Name
    AND ae.StepName = es.Step_Name

    LEFT JOIN Digital_Experience_Analytics_Schema.YPP_Event_Results er ON ae.EventName = er.Event_Name
    AND AE.StepResult=er.Step_Result_Code