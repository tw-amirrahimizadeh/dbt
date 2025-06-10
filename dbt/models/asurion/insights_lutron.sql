{{ config(
    materialized = 'incremental',
    unique_key = ['aggregation_level', 'timestamp', 'id', 'cluster'],
    incremental_strategy = 'delete+insert',
    indexes = [{'columns': ['timestamp'], 'type': 'btree' }],
    tags = ['lutron']
    
) }}

{% if is_incremental()  %}
{% set max_time_query = run_query("select timestamp - interval '2 days' from insights_lutron order by timestamp desc limit 1") %}
{% endif %}
{% if max_time_query %}
  {% set max_time = max_time_query.columns[0].values()[0] %}
{% else %}
  {% set max_time = "1970-01-01" %}
{% endif %}


-- Fetch new raw data since the last run for relevant Lutron IDs
WITH raw_data_filtered AS (
    SELECT
        id,
        cluster,
        value,
        -- Convert timestamp and store as UTC for consistent processing
        (timestamp at time zone 'America/Chicago') as timestamp_utc
    FROM
      
        {{ source('raw_data_prod', 'metric') }}
    WHERE
        id IN (
            'Light Level Discrepancy', 'Lighting Level', 'Lighting Power Used',
            'Loadshed Allowed', 'Loadshed Goal', 'Power Savings By Daylighting',
            'Power Savings By Loadshedding', 'Power Savings By Occupancy/Vacancy',
            'Power Savings By Personal Control', 'Power Savings By Schedules',
            'Power Savings By Tuning'
            )

    {% if is_incremental() %}
        -- Fetch source data newer than the latest data already in the target table (any level), with lookback
        -- Ensure the column name ('timestamp' or 'timestamp_bucket') matches your target table
        AND (timestamp at time zone 'America/Chicago') > '{{max_time}}'::timestamp
    {% else %}
         -- Define your full refresh start date if needed, otherwise it processes all source data
         AND (timestamp at time zone 'America/Chicago') > '2023-01-01' -- Example start date for full refresh
    {% endif %}
),

-- Aggregate NEW raw data to HOURLY (data < 6 months old)
new_hourly_agg AS (
    SELECT
        'hourly' as aggregation_level,
        id,
        cluster,
        -- Use time_bucket for hourly aggregation
        time_bucket('1 hour', timestamp_utc) as timestamp_bucket,
        avg(value) as avg_value,
        sum(value) as sum_value,
        max(value) as max_value,
        min(value) as min_value,
        count(*) as record_count
    FROM raw_data_filtered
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
    WHERE timestamp_utc >= '{{timeline('year')}}'::timestamp
      AND timestamp_utc < '{{timeline('month')}}'::timestamp
    GROUP BY 1, 2, 3, 4
),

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
    WHERE timestamp_utc < '{{timeline('year')}}'::timestamp
    GROUP BY 1, 2, 3, 4
),

{% endif %}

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

-- Add final dimensional columns, formatting, and joins
final_result AS (
    SELECT
        ud.id,
        ud.aggregation_level,
        ud.avg_value as avg, -- Rename back to final desired names
        ud.sum_value as sum,
        ud.min_value as min,
        ud.max_value as max,
        ud.record_count,
        ud.cluster,
        ud.timestamp_bucket as timestamp, -- Final timestamp column name

        -- Common Date/Time Attributes
        ud.timestamp_bucket::DATE as "timestampDate",
        date_part('year', ud.timestamp_bucket)::int as "timestampYear",
        trim(to_char(ud.timestamp_bucket, 'Month'))::text as "timestampMonthName",
        date_part('month', ud.timestamp_bucket)::int as "timestampMonth",
        to_char(ud.timestamp_bucket::DATE, 'Mon YYYY') as "MMYYDate", 

        -- Granularity-Specific Attributes (NULL if not hourly)
        CASE WHEN ud.aggregation_level = 'hourly' THEN date_part('hour', ud.timestamp_bucket)::int ELSE NULL END as "timestampHour",
        CASE WHEN ud.aggregation_level = 'hourly' THEN trim(to_char(ud.timestamp_bucket, 'Day'))::text ELSE NULL END as "timestampDayOfWeekName",
        CASE WHEN ud.aggregation_level = 'hourly' THEN date_part('dow', ud.timestamp_bucket)::int ELSE NULL END as "timestampDayOfWeek",
        CASE WHEN ud.aggregation_level = 'hourly' THEN TO_CHAR(ud.timestamp_bucket, 'FMHH12 AM') ELSE NULL END as "Time AM/PM", -- Lutron specific format

        -- Lutron Specific Flags (Adjust logic if needed based on aggregation level)
        CASE WHEN ud.id like '%Power Savings%' THEN 1 ELSE 0 END as "Power Saving",
        CASE
            WHEN ud.aggregation_level = 'hourly' AND ud.timestamp_bucket::DATE = current_date THEN 'Today'
            WHEN ud.aggregation_level = 'hourly' AND ud.timestamp_bucket::DATE = current_date - interval '1 day' THEN 'Yesterday'
            ELSE 'NA'
        END AS "Today", -- Only meaningful for hourly
        CASE
            WHEN ud.aggregation_level = 'hourly' AND date_part('hour', ud.timestamp_bucket) >= 9 AND date_part('hour', ud.timestamp_bucket) <= 17 THEN 'Working Hours'
            WHEN ud.aggregation_level = 'hourly' THEN 'Off Hours'
            ELSE 'NA' -- Not applicable for monthly/yearly
        END AS "Working Hours",

        -- Join for Zone Info - Select specific columns needed from pb_zones
        COALESCE(pz."Floor", 'Asurion') as "Floor",
        COALESCE(pz."Floor#", 'Asurion') as "Floor#",
        COALESCE(pz."Building", 'Asurion') as "Building",
        COALESCE(pz."Room Type", 'Asurion') as "Room Type",
        COALESCE(pz."room", 'Asurion') as "zone_name",

        'lutron' as vendorname

    FROM
        unioned_data ud
    -- Specific join conditions for Lutron
    LEFT JOIN {{ ref('pb_zones') }} pz
        ON pz.external_id = ud.cluster
        AND pz.cluster_relationship_type = 200 -- Lutron specific type
        AND pz.bldgcode = 'NGHB' -- Lutron specific building code
)

SELECT * FROM final_result