{{ config(
    materialized = 'incremental',
    unique_key = [ 'timestamp', 'id', 'cluster', 'zone_name'],
    incremental_strategy = 'delete+insert',
    indexes = [{'columns': ['timestamp'], 'type': 'btree' }],
    tags = ['alerton']
) }}



-- Fetch new raw data since the last run
WITH raw_data_filtered AS (
    SELECT
        id,
        cluster,
        value,
        (timestamp at time zone 'America/Chicago') as timestamp_utc
    FROM
        {{ source('raw_data_prod', 'metric') }}
    WHERE
        id = ANY ( ARRAY[
            'Setpoint (SP)', 'Space Humidity', 'CO2 ppm',
            'Current Cooling SP', 'Current Heating SP', 'Microset Room Temp'
        ])

    {% if is_incremental() %}
        -- Fetch data newer than the last processed timestamp in the target table, with lookback
        AND  (timestamp at time zone 'America/Chicago') > (select coalesce(max(timestamp), '1970-01-01'::timestamp) from {{ this }}) - interval '5 hours'
        -- Note: Using max(timestamp) assumes 'timestamp' is the column name in the target table. Adjust if it's 'timestamp_bucket'.
        -- Using max timestamp regardless of aggregation level is safer.
    {% else %}
         AND timestamp_utc > '2023-01-01' -- Full refresh start date
    {% endif %}
),

new_hourly_agg AS (
    SELECT
        'hourly' as aggregation_level,
        id,
        cluster,
        time_bucket('1 hour', timestamp_utc) as timestamp_bucket,
        avg(value) as avg_value,
        sum(value) as sum_value,
        max(value) as max_value,
        min(value) as min_value,
        count(*) as record_count
    FROM raw_data_filtered
    -- Only create hourly aggregates for data within the retention period for hourly
    WHERE timestamp_utc >= '{{timeline('month')}}'::timestamp
    GROUP BY 1, 2, 3, 4
),

{% if flags.FULL_REFRESH %}
new_monthly_agg AS (
    SELECT
        'monthly' as aggregation_level,
        id,
        cluster,
        date_trunc('month', timestamp_utc) as timestamp_bucket,
        avg(value) as avg_value,
        sum(value) as sum_value,
        max(value) as max_value,
        min(value) as min_value,
        count(*) as record_count
    FROM raw_data_filtered
    WHERE timestamp_utc >= '{{ one_year_ago }}'::timestamp
      AND timestamp_utc < '{{ six_months_ago }}'::timestamp
    GROUP BY 1, 2, 3, 4
),

-- Aggregate NEW raw data to YEARLY
new_yearly_agg AS (
    SELECT
        'yearly' as aggregation_level,
        id,
        cluster,
        date_trunc('year', timestamp_utc) as timestamp_bucket,
        avg(value) as avg_value,
        sum(value) as sum_value,
        max(value) as max_value,
        min(value) as min_value,
        count(*) as record_count
    FROM raw_data_filtered
    WHERE timestamp_utc < '{{ one_year_ago }}'::timestamp
    GROUP BY 1, 2, 3, 4
),
{% endif %}
-- === Combine all data sources for this run ===
unioned_data AS (
    -- Data aggregated from NEW raw data
    SELECT * FROM new_hourly_agg
    {% if flags.FULL_REFRESH %}
    UNION ALL
    SELECT * FROM new_monthly_agg
    UNION ALL
    SELECT * FROM new_yearly_agg
    {% endif %}
),

-- Add final dimensional columns and formatting
final_result AS (
    SELECT
        ud.id,
        ud.aggregation_level,
        ud.avg_value as avg, -- Rename back to final desired names
        ud.sum_value as sum,
        ud.min_value as min,
        ud.max_value as max,
        ud.record_count, -- Keep record count if needed downstream
        ud.cluster,
        ud.timestamp_bucket as timestamp, -- Final timestamp column name

        -- Common Date/Time Attributes
        ud.timestamp_bucket::DATE as "timestampDate",
        date_part('year', ud.timestamp_bucket)::int as "timestampYear",
        trim(to_char(ud.timestamp_bucket, 'Month'))::text as "timestampMonthName",
        date_part('month', ud.timestamp_bucket)::int as "timestampMonth",

        -- Granularity-Specific Attributes
        CASE WHEN ud.aggregation_level = 'hourly' THEN date_part('hour', ud.timestamp_bucket)::int ELSE NULL END as "timestampHour",
        CASE WHEN ud.aggregation_level = 'hourly' THEN trim(to_char(ud.timestamp_bucket, 'Day'))::text ELSE NULL END as "timestampDayOfWeekName",
        CASE WHEN ud.aggregation_level = 'hourly' THEN date_part('dow', ud.timestamp_bucket)::int ELSE NULL END as "timestampDayOfWeek",

        -- Other Attributes
        split_part(ud.cluster, '/', 3) as "Device type",
        CASE
            WHEN ud.timestamp_bucket::DATE = current_date THEN 'Today'
            WHEN ud.timestamp_bucket::DATE = current_date - interval '1 day' THEN 'Yesterday'
            ELSE 'NA'
        END AS "Today",
        CASE
            WHEN ud.aggregation_level = 'hourly' AND date_part('hour', ud.timestamp_bucket) >= 9 AND date_part('hour', ud.timestamp_bucket) <= 17 THEN 'Working Hours'
            WHEN ud.aggregation_level = 'hourly' THEN 'Off Hours'
            ELSE 'NA'
        END AS "Working Hours",

        -- Join for Zone Info
        COALESCE(pz."Floor", 'Asurion') as "Floor",
        COALESCE(pz."Floor#", 'Asurion') as "Floor#",
        COALESCE(pz."Building", 'Asurion') as "Building",
        COALESCE(pz."Room Type", 'Asurion') as "Room Type",
        COALESCE(pz."room", 'Asurion') as "zone_name",
        'alerton' as vendorname

    FROM
        unioned_data ud
    LEFT JOIN {{ ref('pb_zones') }} pz ON (pz.external_id = ud.cluster) -- Assuming join key is correct
    WHERE pz.cluster_relationship_type = 201 
)

SELECT * FROM final_result
