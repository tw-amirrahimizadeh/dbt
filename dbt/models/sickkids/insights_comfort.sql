{{ config(
    materialized = 'incremental',
    unique_key = ['"roomName"', 'timestamp'],
    strategy = 'delete+insert',
    indexes = [{'columns': ['timestamp'], 'type': 'btree'}], 
    tags = ['sk_comfort'], 
    pre_hook = "Delete from insights_comfort where timestamp > current_timestamp - interval '1 day'" 
) }} 

{% if is_incremental() %}
    {% set max_time = get_max_value('insights_comfort', 'timestamp') %}
{% endif %}

{%- set metric_types = ['co2', 'temp', 'humidity'] -%}

WITH metric_filtered AS (
    SELECT 
        m.cluster,
        m.id,
        time_bucket('1 hour', m.timestamp) AS timestamp,
        avg(m.value) AS value
    FROM metric m
    WHERE m.id IN ('co2', 'temp', 'humidity')
    {% if is_incremental() %}
    AND m."timestamp" > {{ max_time }}
    {% endif %}
    GROUP BY m.cluster, m.id, time_bucket('1 hour', m.timestamp)
),

metrics_pivot AS (
    SELECT 
        timestamp,
        cluster,
        {{ dbt_utils.pivot(
            'id',
            metric_types,
            agg='avg',
            then_value='value',
            else_value = 'null'
        ) }}
    FROM metric_filtered
    GROUP BY timestamp, cluster
),

peoplecount AS (
    SELECT 
        z.zone_name,
        time_bucket('1 hour', m.timestamp) AS timestamp,
        max(m.value) AS value
    FROM metric m
    LEFT JOIN cluster c ON m.cluster = c.external_id
    LEFT JOIN cluster_relationship cr ON c.cluster_id = cr.cluster_id 
        AND cr.cluster_relationship_type = 200
    LEFT JOIN cluster_relationship cr2 ON c.cluster_id = cr2.cluster_id 
        AND cr2.cluster_relationship_type = 201
    JOIN zone z ON COALESCE(cr2.zone_id, cr.zone_id) = z.zone_id
    WHERE m.id = 'PeopleCount_max'
    {% if is_incremental() %}
    AND m.timestamp > {{ max_time }}
    {% endif %}
    GROUP BY z.zone_name, time_bucket('1 hour', m.timestamp)
)

SELECT 
    'comfort' AS subsystem,
    'distech' AS vendor,
    z.zone_name AS "roomName",
    substring(zp2.property_value FROM position(' ' IN substring(zp2.property_value FROM position(' ' IN zp2.property_value) + 1)) + position(' ' IN zp2.property_value) + 1) AS "roomType",
    'PSC' AS "buildingName",
    zp.property_value::integer AS floor,
    m.timestamp AS "timestamp",
    EXTRACT(YEAR FROM m.timestamp) AS timestamp_y,
    DATE_TRUNC('month', m.timestamp::date)::date as timestamp_ym,
    m.timestamp::date AS timestamp_ymd,
    EXTRACT(HOUR FROM m.timestamp) AS "Hour",
    to_char(m.timestamp, 'Day') AS timestamp_weekday,
    m.temp AS temperature,
    m.co2 AS "Co2",
    m.humidity / 100 AS humidity,
    ROUND(GREATEST(0, 1 + 1.666 * LEAST(-0.02222 * m.temp * m.temp + 0.9777 * m.temp - 10.756, 0))::numeric, 2) AS score_temperature,
    ROUND(GREATEST(0, 1 + 1.666 * LEAST(-0.1565 * (m.co2 / 1000) * (m.co2 / 1000), 0))::numeric, 2) AS score_co2,
    ROUND(GREATEST(0, 1 + 1.666 * LEAST(-2.5 * (m.humidity / 100) * (m.humidity / 100) + 2.5 * (m.humidity / 100) - 0.625, 0))::numeric, 2) AS score_humidity,
    ROUND(GREATEST(0, 1 + 
        LEAST(0, 1.666 * LEAST(-0.02222 * m.temp * m.temp + 0.9777 * m.temp - 10.756, 0)) + 
        LEAST(0, 1.666 * LEAST(-0.1565 * (m.co2 / 1000) * (m.co2 / 1000), 0)) +
        LEAST(0, 1.666 * LEAST(-2.5 * (m.humidity / 100) * (m.humidity / 100) + 2.5 * (m.humidity / 100) - 0.625, 0))
    )::numeric, 2) AS score_comfort,
    ROUND(GREATEST(0, 1 + 
        LEAST(0, 1.666 * LEAST(-0.02222 * m.temp * m.temp + 0.9777 * m.temp - 10.756, 0)) + 
        LEAST(0, 1.666 * LEAST(-0.1565 * (m.co2 / 1000) * (m.co2 / 1000), 0)) +
        LEAST(0, 1.666 * LEAST(-2.5 * (m.humidity / 100) * (m.humidity / 100) + 2.5 * (m.humidity / 100) - 0.625, 0))
    )::numeric, 1) AS score_comfort_round,
    pc.value AS occupants_running
FROM metrics_pivot m
LEFT JOIN cluster c ON m.cluster = c.external_id
LEFT JOIN cluster_relationship cr ON c.cluster_id = cr.cluster_id AND cr.cluster_relationship_type = 200
LEFT JOIN cluster_relationship cr2 ON c.cluster_id = cr2.cluster_id AND cr2.cluster_relationship_type = 201
LEFT JOIN zone z ON COALESCE(cr2.zone_id, cr.zone_id) = z.zone_id
LEFT JOIN zone_property zp ON z.zone_id = zp.zone_id AND zp.zone_property_type = 27
LEFT JOIN zone_property zp2 ON z.zone_id = zp2.zone_id AND zp2.zone_property_type = 21
LEFT JOIN peoplecount pc ON z.zone_name = pc.zone_name AND m.timestamp = pc.timestamp