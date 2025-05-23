{{
    config(
        materialized='materialized_view',  
        unique_key=['timestamp_ym', '"roomType"', 'floor', 'hour_binned', 'timestamp_weekday'],
        indexes=[
            {'columns': ['timestamp_ym', 'floor']}  
        ],
        tags=['sk_opp_rooms']
    )
}}

WITH fixed_dimensions AS (
    SELECT 
        day as timestamp_weekday,
        LEFT(day, 3) as weekday_short,
        hour_range as hour_binned,
        room_type as "roomType",
        capacity as roomCapacity_binned,
        score_category as score_comfort
    FROM (
        SELECT *
        FROM unnest(
            ARRAY['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday', 'All Days'],
            ARRAY['Night (12AM-6AM)', 'Morning (6AM-12PM)', 'Afternoon (12PM-6PM)', 'After Hours (6PM-12AM)', 'All Hours'],
            ARRAY['Room', 'Desk', 'All Room Types'],
            ARRAY['No Capacity', 'Small (1-7)', 'Medium (8-15)', 'Large (16-)', 'All Capacities'],
            ARRAY['Score < 80%', 'Score >= 80%', 'All Comfort Levels', 'No Score']
        ) as dims(day, hour_range, room_type, capacity, score_category)
    ) array_
),

-- Get floors
floor_list AS (
    SELECT property_value AS floor
    FROM {{ source('sickkids_prod', 'zone_property') }}
    WHERE zone_property_type = 27
    UNION ALL 
    SELECT 'All Floors'
),

-- Generate time series
time_series AS (
    SELECT 
        date_trunc('month', series)::date as timestamp_ym,
        EXTRACT(YEAR FROM series) AS timestamp_y
    FROM generate_series(
        date_trunc('month', now() - interval '2 year'),
        date_trunc('month', now() + interval '1 month'),
        interval '1 month'
    ) as series
)

SELECT 
    d.weekday_short,
    d.score_comfort,
    d.hour_binned,
    d.timestamp_weekday,
    d."roomType",
    d.roomCapacity_binned as "roomCapacity_binned",
    f.floor,
    t.timestamp_ym::date,
    t.timestamp_y
FROM time_series t
JOIN floor_list f ON true
JOIN fixed_dimensions d ON true
