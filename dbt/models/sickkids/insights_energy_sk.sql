{{ config(
    materialized = 'incremental',
    unique_key=['device', 'timestamp', '"energyComponent"', '"roomName"'],
    strategy = 'delete+insert',
    indexes = [{'columns': ['timestamp'], 'type': 'btree'}], 
    tags = ['sk_energy'], 
    pre_hook = "{% if is_incremental() %} Delete from {{ this }} where timestamp > current_timestamp - interval '1 day' {% endif %}"
) }}

{% if is_incremental() %}
    {% set max_time = get_max_value(this.identifier, 'timestamp') %}
{% endif %}

WITH base_metrics AS (
    SELECT 
        cluster,
        id,
        max(value) AS value,
        time_bucket('1 hour', timestamp) AS bucket
    FROM {{ source('sickkids_prod', 'metric') }} 
    WHERE id IN ('KW Total', 'KVA Total', 'KW Demand', 'KW Peak Demand', 'KVA Demand', 'KVA Peak Demand')
    {% if is_incremental() %}
        AND  "timestamp" >= {{ max_time }}
    {% else %}
        AND "timestamp" >= '2024-04-01'
    {% endif %}
    GROUP BY time_bucket('1 hour', timestamp), cluster, id
),

occupancy_metrics AS (
    SELECT 
        SUM(value) / 4 AS value,
        time_bucket('1 hour', timestamp) AS bucket
    FROM {{ source('sickkids_prod', 'metric') }}
    WHERE id = 'PeopleCount_max'
    {% if is_incremental() %}
        AND "timestamp" >= {{max_time}}
    {% endif %}
    GROUP BY time_bucket('1 hour', timestamp)
),

temperature_metrics AS (
    SELECT 
        avg(value) AS value,
        time_bucket('1 hour', timestamp) AS bucket
    FROM {{ source('sickkids_prod', 'metric') }}
    WHERE id = 'temp'
    {% if is_incremental() %}
        AND "timestamp" >= {{max_time}}
    {% endif %}
    GROUP BY time_bucket('1 hour', timestamp)
),

weather_metrics AS (
    SELECT 
        avg(temperature) AS value,
        time_bucket('1 hour', timestamp) AS bucket
    FROM {{ source('sickkids_prod', 'insights_weather') }}
    {% if is_incremental() %}
        WHERE "timestamp" >= {{max_time}}
    {% endif %}
    GROUP BY time_bucket('1 hour', timestamp)
),

fault_metrics AS (
    SELECT 
        COUNT(DISTINCT id) as value,
        time_bucket('1 hour', timestamp) as bucket
    FROM {{ source('sickkids_prod', 'dti_fdd_fault') }}
    {% if is_incremental() %}
        WHERE "timestamp" >= {{max_time}}
    {% endif %}
    GROUP BY time_bucket('1 hour', timestamp)
),

work_orders_closed AS (
    SELECT 
        time_bucket('1 hour', date_completed) AS bucket,
        COUNT(DISTINCT external_id) AS value
    FROM {{ source('sickkids_prod', 'work_order_ticket') }}
    WHERE status = 'Com'
    GROUP BY time_bucket('1 hour', date_completed)
),

work_orders_opened AS (
    SELECT 
        time_bucket('1 hour', created) AS bucket,
        COUNT(DISTINCT external_id) AS value
    FROM {{ source('sickkids_prod', 'work_order_ticket') }}
    WHERE status != 'Com'
    GROUP BY time_bucket('1 hour', created)
)

SELECT
    mm.id AS subsystem,
    'carma' AS vendor,
    mm.id AS "energyComponent",
    mm.cluster AS device,
    mm.value,
    z.zone_name AS "roomName",
    'PSC' AS "buildingName",
    zp.property_value::integer AS floor,
    mm.bucket AS "timestamp",
    mm.bucket AS "timestamp_ymdh",
    EXTRACT(YEAR FROM mm.bucket::timestamp) AS timestamp_y,
    DATE_TRUNC('month', mm.bucket::date)::date AS timestamp_ym,
    mm.bucket::date AS timestamp_ymd,
    to_char(mm.bucket, 'Day') AS timestamp_weekday,
    to_char(mm.bucket, '"Q"Q YYYY') AS timestamp_quarter,
    CONCAT('0001-', 
           LPAD(CAST(EXTRACT(MONTH FROM mm.bucket) AS TEXT), 2, '0'), '-', 
           LPAD(CAST(EXTRACT(DAY FROM mm.bucket) AS TEXT), 2, '0')) as timestamp_md,
    EXTRACT(HOUR FROM mm.bucket::timestamp) AS "Hour",
    CASE
        WHEN EXTRACT(MONTH FROM mm.bucket) IN (12, 1, 2) THEN 'Winter'
        WHEN EXTRACT(MONTH FROM mm.bucket) IN (3, 4, 5) THEN 'Spring'
        WHEN EXTRACT(MONTH FROM mm.bucket) IN (6, 7, 8) THEN 'Summer'
        WHEN EXTRACT(MONTH FROM mm.bucket) IN (9, 10, 11) THEN 'Autumn'
    END AS "Season",
    CASE
        WHEN EXTRACT(MONTH FROM mm.bucket) <= 4 
        THEN 'May ' || (EXTRACT(YEAR FROM mm.bucket) - 1)::text || ' - April ' || EXTRACT(YEAR FROM mm.bucket)::text
        ELSE 'May ' || EXTRACT(YEAR FROM mm.bucket)::text || ' - April ' || (EXTRACT(YEAR FROM mm.bucket) + 1)::text
    END AS base_period,
    CASE 
        WHEN mm.bucket < NOW() THEN 'Historical'
        ELSE 'Expected'
    END AS historical_expected,
    CASE
        WHEN mm.id = 'KW Total' THEN ira.value * mm.value
        ELSE NULL
    END AS CommodityCostDaily,
    CASE
        WHEN mm.cluster LIKE '%401939%' THEN 'Mechanical Load'
        WHEN mm.cluster LIKE '%401940%' THEN 'Emergency Load'
        ELSE ''
    END AS system,
    SUBSTRING(mm.cluster, 22) AS device_short,
    SUBSTRING(mm.cluster, LENGTH(mm.cluster) - POSITION('/' IN REVERSE(mm.cluster)) + 2) as controller_meter,
    SUBSTRING(mm.cluster, 22, 6) as controller,
    COALESCE(occ.value::int, 0) as occupants_building,
    COALESCE(fm.value::int, 0) as hourly_faults_detected,
    CASE
        WHEN COALESCE(fm.value::int, 0) = 0 THEN '0'
        WHEN fm.value <= 10 THEN '1-10'
        WHEN fm.value <= 50 THEN '11-50'
        WHEN fm.value <= 100 THEN '51-100'
        ELSE '101+'
    END as daily_faults_detected_binned,
    COALESCE(wo_open.value, 0) as hourly_opened_tickets,
    COALESCE(wo_closed.value, 0) as hourly_closed_tickets,
    ROUND(tm.value::NUMERIC, 1) - ROUND(iw.value::NUMERIC, 1) as in_out_temp_diff
FROM base_metrics mm
JOIN{{ source('sickkids_prod', 'cluster') }} c 
    ON mm.cluster = c.external_id
JOIN {{ source('sickkids_prod', 'cluster_relationship') }} cr 
    ON c.cluster_id = cr.cluster_id
JOIN {{ source('sickkids_prod', 'zone') }} z 
    ON z.zone_id = cr.zone_id
JOIN {{ source('sickkids_prod', 'zone_property') }} zp 
    ON cr.zone_id = zp.zone_id 
    AND zp.zone_property_type = 27
LEFT JOIN {{ source('sickkids_prod', 'insights_energy_rate') }} ira 
    ON mm.bucket = time_bucket('1 hour', ira."timestamp")
    AND ira.subsystem = 'fddElectricalRate'
LEFT JOIN occupancy_metrics occ 
    ON mm.bucket = occ.bucket
LEFT JOIN temperature_metrics tm 
    ON mm.bucket = tm.bucket
LEFT JOIN fault_metrics fm 
    ON mm.bucket = fm.bucket
LEFT JOIN weather_metrics iw 
    ON mm.bucket = iw.bucket
LEFT JOIN work_orders_closed wo_closed 
    ON mm.bucket = wo_closed.bucket
LEFT JOIN work_orders_opened wo_open 
    ON mm.bucket = wo_open.bucket