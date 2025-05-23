{{ config(
    materialized = 'materialized_view',
    unique_key = ['roomName', 'timestamp'],
    tags = ['sk_comfort']
) }}

-- Unaggregated data from the last 2 months
WITH recent_data AS (
    SELECT *
    FROM {{ ref('insights_comfort') }}
    WHERE "timestamp" >= CURRENT_DATE - INTERVAL '2 months'
),

-- Combined aggregated data for older than 2 months
aggregated_data AS (
    SELECT 
        subsystem,
        vendor,
        "roomName",
        "roomType",
        "buildingName",
        floor,
        MIN("timestamp") AS "timestamp",
        MIN("timestamp_y") AS "timestamp_y",
        MIN("timestamp_ym") AS "timestamp_ym",
        MIN("timestamp_ymd") AS "timestamp_ymd",
        MIN("Hour") AS "Hour",
        MIN("timestamp_weekday") AS "timestamp_weekday",
        AVG("temperature") AS "temperature",
        AVG("Co2") AS "Co2",
        AVG("humidity") AS "humidity",
        AVG("score_temperature") AS "score_temperature",
        AVG("score_co2") AS "score_Co2",
        AVG("score_humidity") AS "score_humidity",
        AVG("score_comfort") AS "score_comfort",
        AVG("score_comfort_round") AS "score_comfort_round",
        SUM("occupants_running") AS "occupants_running"
    FROM {{ ref('insights_comfort') }}
    WHERE "timestamp" < CURRENT_DATE - INTERVAL '2 months'
    GROUP BY 
        CASE 
            WHEN "timestamp" >= CURRENT_DATE - INTERVAL '6 months' THEN time_bucket('06:00:00'::interval, "timestamp")
            ELSE "timestamp_ymd"
        END,
        subsystem, 
        vendor, 
        "roomName", 
        "roomType", 
        "buildingName", 
        floor
)

-- Combine all data
SELECT * FROM recent_data
UNION ALL
SELECT * FROM aggregated_data