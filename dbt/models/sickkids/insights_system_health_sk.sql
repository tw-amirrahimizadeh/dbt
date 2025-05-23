{{
    config(
        materialized='incremental',
        unique_key=['timestamp', 'subsystem'],
        strategy='delete+insert',
        indexes=[
            {'columns': ['timestamp', 'subsystem'], 'type': 'btree'}, 
            {'columns': ['status', 'timestamp'], 'type': 'btree'}   
        ],
        tags=['sk_system_health'])
}}

{%- set time_bucket_interval = '00:15:00' -%}
{%- set min_date = '2024-01-01' -%}

WITH base_ranges AS (
    SELECT
        GREATEST(
            '{{ min_date }}'::timestamp,
            date_trunc('hour', (
                SELECT min(timestamp)
                FROM {{ source('sickkids_prod', 'subsystem_health') }}
            ))
        ) as start_time,
        date_trunc('hour', current_timestamp) as end_time
),

time_series AS (
    SELECT ts
    FROM base_ranges,
         generate_series(
            start_time,
            end_time,
            '{{ time_bucket_interval }}'::interval
         ) gs(ts)
    {% if is_incremental() %}
    WHERE ts > (SELECT max(timestamp) FROM {{ this }})
    {% endif %}
),

subsystems AS (
    SELECT DISTINCT 
        id,
        vendor,
        substring(
            description 
            from position('(' in description) + 1 
            for position(')' in description) - position('(' in description) - 1
        ) as system_description
    FROM {{ source('sickkids_prod', 'subsystem') }}
),

health_status AS (
    SELECT 
        subsystem,
        time_bucket('{{ time_bucket_interval }}'::interval, timestamp) AS bucket,
        max(status)::integer AS status_value  -- Pre-cast to integer
    FROM {{ source('sickkids_prod', 'subsystem_health') }}
    {% if is_incremental() %}
    WHERE timestamp > (SELECT max(timestamp) FROM {{ this }})
    {% endif %}
    GROUP BY 
        subsystem,
        time_bucket('{{ time_bucket_interval }}'::interval, timestamp)
)

SELECT
    s.id AS subsystem,
    s.vendor,
    s.system_description,
    COALESCE(h.status_value, 0) AS "statusNum",
    CASE
        WHEN COALESCE(h.status_value, 0) = 1 THEN 'Healthy'
        ELSE 'UnHealthy'
    END as status,
    1 - COALESCE(h.status_value, 0) as "statusNum_opp",
    ts::date AS timestamp_ymd,
    DATE_TRUNC('month', ts::date)::date as timestamp_ym,
    EXTRACT(YEAR FROM ts) AS timestamp_y,
    EXTRACT(HOUR FROM ts) AS "Hour",
    to_char(ts, 'Day') AS timestamp_weekday,
    ts AS "timestamp"
FROM time_series t
CROSS JOIN subsystems s
LEFT JOIN health_status h 
    ON h.subsystem = s.id 
    AND t.ts = h.bucket