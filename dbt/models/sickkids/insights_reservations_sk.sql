{{
    config(
        materialized='incremental',
        unique_key=['"meetingId"', '"startTime"', '"roomName"'],
        strategy='delete+insert',
        indexes=[
            {'columns': ['"startTime"'], 'type': 'btree'},
            {'columns': ['"endTime"'], 'type': 'btree'},
            {'columns': ['"roomName"'], 'type': 'btree'}
        ],
        tags=['sk_reservations']
    )
}}

WITH reservation_base AS (
    SELECT
        r.*,
        z1.zone_name,
        ezt.name AS room_type,
        zp.property_value AS floor_value,
        zp1.property_value AS room_capacity,
        eba.details AS status_details,
        CASE
            WHEN zp1.property_value IS NULL THEN NULL
            WHEN cardinality(r.guests_id) < 1 THEN 0
            ELSE ROUND(cardinality(r.guests_id)::integer / zp1.property_value::integer, 2)
        END AS capacity_ratio
    FROM {{ source('sickkids_prod', 'reservation') }} r
    LEFT JOIN {{ source('sickkids_prod', 'zone') }} z1 
        ON z1.zone_id = r.zone_id
    LEFT JOIN {{ source('sickkids_prod', 'enum_zone_type') }} ezt 
        ON z1.zone_type = ezt.id
    LEFT JOIN {{ source('sickkids_prod', 'zone_property') }} zp 
        ON z1.zone_id = zp.zone_id 
        AND zp.zone_property_type = 27
    LEFT JOIN {{ source('sickkids_prod', 'zone_property') }} zp1 
        ON z1.zone_id = zp1.zone_id  AND zp1.zone_property_type = 11
    LEFT JOIN {{ source('sickkids_prod', 'enum_booking_action') }} eba 
        ON r.status = eba.id
    {% if is_incremental() %}
    WHERE r.start_time > (SELECT max("startTime") FROM {{ this }}) - interval '1 day'
    {% endif %}
)

SELECT
    'reservation'::text AS subsystem,
    'exchange'::text AS vendor,
    external_id AS "meetingId",
    online_meeting_url is not NULL AS online,
    'PSC'::text AS "buildingName",
    zone_name AS "roomName",
    room_type AS "roomType",
    floor_value::integer AS floor,
    room_capacity AS "roomCapacity",
    cardinality(guests_id) AS attendees,
    0 AS "onlineAttendees",
    start_time AS "startTime",
    EXTRACT(YEAR FROM start_time::timestamp) AS timestamp_y,
    DATE_TRUNC('month', start_time::date)::date AS timestamp_ym,
    start_time::date AS timestamp_ymd,
    EXTRACT(HOUR FROM start_time::timestamp) AS "Hour",
    CASE 
        WHEN EXTRACT(HOUR FROM start_time::timestamp) <= 2 
            OR EXTRACT(HOUR FROM start_time::timestamp) >= 23 THEN 'Night (11PM-2AM)'
        WHEN EXTRACT(HOUR FROM start_time::timestamp) <= 6 THEN 'Morning (3AM-6AM)'
        WHEN EXTRACT(HOUR FROM start_time::timestamp) <= 10 THEN 'Day Start (7AM-10AM)'
        WHEN EXTRACT(HOUR FROM start_time::timestamp) <= 14 THEN 'Day Mid (11AM-2PM)'
        WHEN EXTRACT(HOUR FROM start_time::timestamp) <= 18 THEN 'Day End (3PM-6PM)'
        ELSE 'Evening (6PM-10PM)'
    END AS hour_binned,
    to_char(start_time, 'Day') AS timestamp_weekday,
    end_time AS "endTime",
    status_details AS status,
    created_at AS "statusTime",
    ROUND(EXTRACT(EPOCH FROM (end_time - start_time)) / 60.0 / 10) * 10 as "meetingLength",
    capacity_ratio as "capacityReached",
    ROUND(capacity_ratio, 1) as "capacityReached_rounded",
    CASE
        WHEN room_capacity IS NULL THEN 'Unknown Capacity'
        WHEN cardinality(guests_id) < 1 THEN 'Booked too Big'
        WHEN capacity_ratio < 0.5 THEN 'Booked too Big'
        WHEN capacity_ratio > 1 THEN 'Booked too Small'
        ELSE 'Booked Correctly'
    END as "appropriateBook",
    CASE
        WHEN room_capacity IS NULL THEN NULL
        ELSE room_capacity::integer - cardinality(guests_id)::integer
    END as "emptySeats"
FROM reservation_base