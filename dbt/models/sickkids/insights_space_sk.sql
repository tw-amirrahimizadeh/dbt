{{ config(
    materialized = 'materialized_view',
    unique_key = ['roomName', 'timestamp'],
    tags = ['sk_space']
) }}

-- Unaggregated data from the last 2 months
WITH recent_data AS (
    SELECT 
        subsystem,
        vendor,
        roomName AS roomName,
        buildingname AS buildingName,
        floor,
        floor_binned,
        value,
        "timestamp",
        "timestamp_h",
        "timestamp_y",
        "timestamp_ym",
        "timestamp_ymd",
        "timestamp_weekday",
        hour AS Hour,
        hour_binned,
        roomutilization AS roomUtilization,
        roomcapacity AS roomCapacity,
        roomcapacity_binned AS roomCapacity_binned,
        roomtype AS roomType,
        opentickets AS OpenTickets,
        statusmacro AS statusMacro,
        appropriatebook AS appropriateBook,
        coalesce(score_comfort, 'Not Available') as score_comfort,
        value AS value_avg,
        1 AS data_points,
        CASE WHEN value <> 0 THEN 1 ELSE 0 END AS time_used,
        CASE WHEN roomutilization > 0 THEN roomutilization ELSE NULL END AS space_used
    FROM {{ ref('insights_space_optimization') }}
    WHERE "timestamp" >= CURRENT_DATE - INTERVAL '2 months'
      AND roomname NOT LIKE 'L%'
),

-- Aggregated data older than 2 months
aggregated_data AS (
    SELECT 
        subsystem,
        vendor,
        roomName AS roomName,
        buildingname AS buildingName,
        floor,
        floor_binned,
        SUM(value) AS value,
        MIN("timestamp") AS "timestamp",
        MIN("timestamp_h") AS "timestamp_h",
        MIN("timestamp_y") AS "timestamp_y",
        MIN("timestamp_ym") AS "timestamp_ym",
        "timestamp_ymd",
        MIN("timestamp_weekday") AS "timestamp_weekday",
        MIN(hour) AS Hour,
        hour_binned,
        AVG(roomutilization) AS roomUtilization,
        AVG(roomcapacity) AS roomCapacity,
        MIN(roomcapacity_binned) AS roomCapacity_binned,
        roomtype AS roomType,
        opentickets AS OpenTickets,
        statusmacro AS statusMacro,
        appropriatebook AS appropriateBook,
        coalesce(score_comfort, 'Not Available') as score_comfort,
        AVG(value) AS value_avg,
        COUNT(DISTINCT "timestamp") AS data_points,
        SUM(CASE WHEN value <> 0 THEN 1 ELSE 0 END) / COUNT(value) AS time_used,
        AVG(CASE WHEN roomutilization > 0 THEN roomutilization ELSE NULL END) AS space_used
    FROM {{ ref('insights_space_optimization') }}
    WHERE "timestamp" < CURRENT_DATE - INTERVAL '2 months'
      AND roomname NOT LIKE 'L%'
    GROUP BY 
        subsystem, 
        vendor, 
        roomName, 
        roomType, 
        buildingName, 
        floor, 
        floor_binned,
        "timestamp_ymd",
        hour_binned, 
        OpenTickets, 
        statusMacro, 
        appropriateBook, 
        score_comfort
)

-- Combine all data
SELECT * FROM recent_data
UNION ALL
SELECT * FROM aggregated_data