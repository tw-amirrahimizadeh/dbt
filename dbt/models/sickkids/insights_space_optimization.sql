{{ config(
    materialized = 'incremental',
    unique_key = ['roomname', 'value', 'timestamp'],
    strategy = 'delete+insert',
    indexes = [{'columns': ['timestamp'], 'type': 'btree'}], 
    tags = ['sk_space'], 
    pre_hook = "Delete from insights_space_optimization where timestamp > current_timestamp - interval '1 day'" 
) }} 

{% if is_incremental() %}
    {% set max_time = get_max_value('insights_space_optimization', 'timestamp') %}
{% endif %}

WITH hourly_people_count AS (
    -- Get maximum hourly people count per cluster
    SELECT 
        cluster,
        MAX(value) AS value,
        time_bucket('1 hour', timestamp) AS hour
    FROM metric
    WHERE id = 'PeopleCount_max'
        AND timestamp > {{max_time}}
    GROUP BY cluster, time_bucket('1 hour', timestamp)
),
room_metrics AS (
    -- Get hourly average environmental metrics per room
    SELECT 
        z.zone_name,
        AVG(m.value) AS value,
        time_bucket('1 hour', m.timestamp) AS hour,
        m.id AS metric_type
    FROM metric m
    JOIN cluster c ON m.cluster = c.external_id
    JOIN cluster_relationship cr ON c.cluster_id = cr.cluster_id AND cr.cluster_relationship_type = 201
    JOIN zone z ON cr.zone_id = z.zone_id
    JOIN zone_property zp ON z.zone_id = zp.zone_id
    WHERE zp.zone_property_type = 27
    AND m.id IN ('co2', 'temp', 'humidity', 'TempSetPoint')
        AND m.timestamp > {{max_time}}
    GROUP BY z.zone_name, time_bucket('1 hour', m.timestamp), m.id
), 

max_guests_per_room AS (
    SELECT
        r.zone_id,
        MAX(array_length(r.guests_id, 1)) AS max_guests
    FROM reservation r
    WHERE r.status >= 0
    GROUP BY r.zone_id
)


SELECT 
    -- Basic room information
    'density' AS subsystem,
    'density' AS vendor,
    z.zone_name AS roomname,
    'PSC' AS buildingname,
    zp_floor.property_value::integer AS floor,
    CASE 
        WHEN zp_floor.property_value::integer < 0 THEN 'Basement'
        WHEN zp_floor.property_value::integer >= 0 AND zp_floor.property_value::integer < 8 THEN 'Low (0-7)'
        WHEN zp_floor.property_value::integer >= 8 AND zp_floor.property_value::integer < 16 THEN 'Medium (8-15)'
        ELSE 'High (16-)'
    END AS floor_binned,
    
    -- Occupancy data
    pc.value AS value,
    pc.hour AS timestamp,
    pc.hour AS timestamp_h,
    date_part('year', pc.hour) AS timestamp_y,
    DATE_TRUNC('month', pc.hour)::date AS timestamp_ym,
    pc.hour::date AS timestamp_ymd,
    TO_CHAR(pc.hour, 'Day') AS timestamp_weekday,
    EXTRACT(HOUR FROM pc.hour) AS "hour",
    CASE 
        WHEN EXTRACT(HOUR FROM pc.hour) < 6 THEN 'Night (12AM-6AM)'
        WHEN EXTRACT(HOUR FROM pc.hour) < 12 THEN 'Morning (6AM-12PM)'
        WHEN EXTRACT(HOUR FROM pc.hour) < 18 THEN 'Afternoon (12PM-6PM)'
        ELSE 'Evening (6PM-12AM)'
    END AS hour_binned,
    CAST(pc.value AS NUMERIC) / NULLIF(zp_capacity.property_value::NUMERIC, 0) AS roomUtilization,

    zp_capacity.property_value::integer AS roomcapacity,
    CASE 
        WHEN zp_capacity.property_value::integer IS NULL THEN 'No Capacity'
        WHEN zp_capacity.property_value::integer < 8 THEN 'Small (1-7)'
        WHEN zp_capacity.property_value::integer >= 8 AND zp_capacity.property_value::integer < 16 THEN 'Medium (8-15)'
        ELSE 'Large (16-)'
    END AS roomcapacity_binned,
    
    -- Room status
    ezt.name AS roomtype,
    CASE WHEN EXISTS (
        SELECT 1 FROM work_order_ticket wot 
        WHERE wot.zone_id = z.zone_id 
        AND wot.created <= pc.hour 
        AND wot.date_completed >= pc.hour
        LIMIT 1
    ) THEN 'Open Ticket(s)' ELSE 'No Tickets' END AS opentickets,
    
    -- Booking status and appropriateness
    CASE WHEN EXISTS (
        SELECT 1 FROM reservation r 
        WHERE r.status >= 0 
        AND r.zone_id = z.zone_id 
        AND r.start_time <= pc.hour 
        AND r.end_time >= pc.hour
        LIMIT 1
    ) THEN 'Booked' ELSE 'Not Booked' END AS statusmacro,
    CASE
        WHEN EXISTS (
            SELECT 1 FROM reservation r
            WHERE r.status >= 0
            AND r.zone_id = z.zone_id
            AND r.start_time <= pc.hour
            AND r.end_time >= pc.hour
        ) AND zp_capacity.property_value IS NOT NULL
        THEN
            CASE
                WHEN mgpr.max_guests > zp_capacity.property_value::int THEN 'Booked too Small'
                WHEN mgpr.max_guests < (zp_capacity.property_value::int * 0.5) THEN 'Booked too Big'
                ELSE 'Booked Correctly'
            END
        ELSE 'Not Booked'
    END AS appropriatebook,
    
    -- Comfort score based on environmental metrics
    CASE
        WHEN rm_temp.value IS NULL OR rm_co2.value IS NULL OR rm_humidity.value IS NULL THEN NULL
        WHEN ROUND(
            CAST(
                1 +
                (1.666 * LEAST(-0.02222 * (rm_temp.value) * (rm_temp.value) + 0.9777 * (rm_temp.value) - 10.756, 0)) + 
                (1.666 * LEAST(-0.1565 * (rm_co2.value / 1000) * (rm_co2.value / 1000), 0)) +
                (1.666 * LEAST(-2.5 * (rm_humidity.value / 100) * (rm_humidity.value / 100) + 2.5 * (rm_humidity.value / 100) - 0.625, 0))
            AS NUMERIC), 2) >= 0.8 THEN 'Score >= 80%'
        ELSE 'Score < 80%'
    END AS score_comfort

FROM hourly_people_count pc
JOIN cluster c ON pc.cluster = c.external_id
JOIN cluster_relationship cr ON c.cluster_id = cr.cluster_id
JOIN zone z ON z.zone_id = cr.zone_id
LEFT JOIN zone_property zp_floor ON z.zone_id = zp_floor.zone_id AND zp_floor.zone_property_type = 27
LEFT JOIN zone_property zp_capacity ON z.zone_id = zp_capacity.zone_id AND zp_capacity.zone_property_type = 11
LEFT JOIN enum_zone_type ezt ON z.zone_type = ezt.id
LEFT JOIN max_guests_per_room mgpr ON z.zone_id = mgpr.zone_id
LEFT JOIN room_metrics rm_temp ON pc.hour = rm_temp.hour AND z.zone_name = rm_temp.zone_name AND rm_temp.metric_type = 'temp'
LEFT JOIN room_metrics rm_co2 ON pc.hour = rm_co2.hour AND z.zone_name = rm_co2.zone_name AND rm_co2.metric_type = 'co2'
LEFT JOIN room_metrics rm_humidity ON pc.hour = rm_humidity.hour AND z.zone_name = rm_humidity.zone_name AND rm_humidity.metric_type = 'humidity'
