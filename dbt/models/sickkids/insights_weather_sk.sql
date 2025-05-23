{{
    config(
        materialized='materialized_view',
        indexes=[{'columns': ['timestamp'], 'type': 'btree'}],
        tags=['sk_weather']
    )
}}

WITH forecast_data AS (
    SELECT 
        (temperaturemin + temperaturemax)/2 as temperature,  
        forecaststart as timestamp,
        DATE_TRUNC('month', forecaststart::date)::date as timestamp_ym,
        forecaststart::date AS timestamp_ymd,
        time_bucket('01:00:00'::interval, forecaststart) AS timestamp_ymdh,
        'Expected' AS historical_expected,
        ABS(18 - ((temperaturemin + temperaturemax)/2)) / 2 AS DD,
        CASE
            WHEN ((temperaturemin + temperaturemax)/2) < 18 THEN 'Heating'
            ELSE 'Cooling'
        END as heating_cooling
    FROM {{ source('sickkids_prod', 'insights_weather_forecast') }}
    WHERE forecastlabel <> 'RestOfDay'
    AND timestamp = (
        SELECT MAX(timestamp) 
        FROM {{ source('sickkids_prod', 'insights_weather_forecast') }}
    )
),

historical_data AS (
    SELECT
        w.temperature,
        w.timestamp,
        DATE_TRUNC('month', w.timestamp::date)::date as timestamp_ym,
        w.timestamp::date AS timestamp_ymd,
        time_bucket('01:00:00'::interval, w.timestamp) AS timestamp_ymdh,
        'Historical' AS historical_expected,
        ABS(18 - w.temperature) / 48 AS DD,
        CASE
            WHEN w.temperature < 18 THEN 'Heating'
            ELSE 'Cooling'
        END as heating_cooling
    FROM {{ source('sickkids_prod', 'insights_weather') }} w 
)

SELECT * FROM forecast_data
UNION ALL
SELECT * FROM historical_data