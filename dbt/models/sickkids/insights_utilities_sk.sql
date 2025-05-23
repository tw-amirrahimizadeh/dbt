{{
    config(
        materialized='incremental',
        unique_key=['timestamp', 'subsystem'],
        strategy='delete+insert',
        indexes=[
            {'columns': ['timestamp'], 'type': 'btree'},
            {'columns': ['timestamp_ymdh'], 'type': 'btree'},
            {'columns': ['subsystem'], 'type': 'btree'}
        ],
        tags=['sk_utilities'],
        pre_hook = "{% if is_incremental() %} Delete from insights_utilities_sk where timestamp > current_timestamp - interval '1 day' {% endif %}"
    )
}}

{%- set time_bucket_interval = '00:15:00' -%}


WITH utility_metrics AS (
    SELECT 
        m.value,
        CASE
            WHEN left(m.id, 2) = 'NG' THEN 'Gas'
            ELSE 'Water'
        END AS subsystem,
        time_bucket('{{time_bucket_interval}}', m.timestamp) as bucketed_time
    FROM {{ source('sickkids_prod', 'metric') }} m
    WHERE m.id IN ('NG_Consumption', 'WM_Consumption', 'WM2_Consumption')
    {% if is_incremental() %}
        AND m.timestamp > (SELECT max(timestamp) FROM {{ this }})
    {% endif %}
), 

metric_agg as (

select subsystem, bucketed_time, sum(value) as value 
from utility_metrics
group by subsystem, bucketed_time

)

SELECT 
    value,
    bucketed_time as "timestamp",
    time_bucket('01:00:00'::interval, bucketed_time) AS "timestamp_ymdh",
    EXTRACT(YEAR FROM bucketed_time::timestamp) AS timestamp_y,
    DATE_TRUNC('month', bucketed_time)::date as timestamp_ym,
    bucketed_time::date AS timestamp_ymd,
    to_char(bucketed_time, 'Day') AS timestamp_weekday,
    left(to_char(bucketed_time, 'Day'), 3) AS weekday_short,
    CONCAT('W', 
        EXTRACT(WEEK FROM bucketed_time), 
        ' ', 
        EXTRACT(YEAR FROM bucketed_time::timestamp)
    ) as timestamp_week,
    to_char(bucketed_time, '"Q"Q YYYY') AS timestamp_quarter,
    EXTRACT(HOUR FROM bucketed_time::timestamp) AS "Hour",
    CASE 
        WHEN EXTRACT(HOUR FROM bucketed_time::timestamp) <= 2 
            OR EXTRACT(HOUR FROM bucketed_time::timestamp) >= 23 
            THEN 'Night (11PM-2AM)'
        WHEN EXTRACT(HOUR FROM bucketed_time::timestamp) <= 6 
            THEN 'Morning (3AM-6AM)'
        WHEN EXTRACT(HOUR FROM bucketed_time::timestamp) <= 10 
            THEN 'Day Start (7AM-10AM)'
        WHEN EXTRACT(HOUR FROM bucketed_time::timestamp) <= 14 
            THEN 'Day Mid (11AM-2PM)'
        WHEN EXTRACT(HOUR FROM bucketed_time::timestamp) <= 18 
            THEN 'Day End (3PM-6PM)'
        ELSE 'Evening (6PM-10PM)'
    END AS "Hour_binned",
    subsystem,
    'distech' AS vendor
FROM metric_agg