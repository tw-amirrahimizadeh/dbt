{{ config(
    materialized = 'incremental',
    unique_key = ['aggregation_level', 'timestamp', 'id', 'cluster'],
    incremental_strategy = 'delete+insert',
    indexes = [{'columns': ['timestamp'], 'type': 'btree' }],
    tags = ['vergesense_agg'],
    post_hook = [
        "DELETE FROM {{ this }} WHERE aggregation_level = 'hourly' AND timestamp < '{{ six_months_ago }}';",
        "DELETE FROM {{ this }} WHERE aggregation_level = 'monthly' AND timestamp < '{{ one_year_ago }}';"
        ]
) }}

{% set six_months_ago_query = run_query("select date_trunc('month', current_date - interval '6 months')") %}

{% if six_months_ago_query %}
    {% set six_months_ago = six_months_ago_query.columns[0][0] %}
{% endif %}

{% set one_year_ago_query = run_query("select date_trunc('year', current_date - interval '1 year')") %}
{% if one_year_ago_query %}
    {% set one_year_ago = one_year_ago_query.columns[0][0] %}
{% endif %}

-- Fetch new raw peopleCount data since the last run
WITH raw_data_filtered AS (
    SELECT
        id, -- Should always be 'peopleCount' based on WHERE clause
        cluster,
        value,
        -- Calculate occupied flag early
        CASE WHEN value > 0 THEN 1 ELSE 0 END AS occupied_flag,
        -- Convert timestamp and store as UTC
        (timestamp AT TIME ZONE 'America/Chicago') as timestamp_utc
    FROM
        {{ source('raw_data_prod', 'metric') }}
    WHERE
        id = 'peopleCount' -- Filter for specific VergeSense metric

    {% if is_incremental() %}
        -- Standard incremental filter based on target table's max timestamp
        AND timestamp_utc > (select coalesce(max(timestamp), '1970-01-01'::timestamp) from {{ this }}) - interval '2 days'
    {% else %}
         -- Standard full refresh condition (process data after this date)
         AND timestamp_utc >= '2023-01-01' -- Example start date
    {% endif %}
)

-- === Compaction Logic (Only runs during incremental builds) ===
{% if is_incremental() %}
,
-- Select monthly records older than 1 year, eligible for yearly aggregation
monthly_eligible_for_yearly AS (
    SELECT
        id,
        cluster,
        timestamp, -- Original timestamp for grouping
        -- Assumes these columns exist in {{ this }} (insights_occupancy table)
        sum as sum_val,
        max as max_val,
        min as min_val,
        avg as avg_val, -- Keep for inspection, but recalculate
        mins, -- Occupied intervals/minutes count
        record_count -- Essential for accurate AVG re-aggregation
    FROM {{ this }} -- Read from target table itself
    WHERE aggregation_level = 'monthly'
      AND timestamp < '{{ one_year_ago }}'::timestamp
),

-- Aggregate eligible monthly records -> yearly
yearly_agg AS (
    SELECT
        id,
        cluster,
        'yearly' as aggregation_level,
        date_trunc('year', timestamp) as timestamp_bucket,
        -- Recalculate AVG, aggregate others including mins
        SUM(sum_val) / NULLIF(SUM(record_count), 0) as avg_value,
        SUM(sum_val) as sum_value,
        MIN(min_val) as min_value,
        MAX(max_val) as max_value,
        SUM(mins) as mins, -- Sum the occupied counts from monthly records
        SUM(record_count) as record_count
    FROM monthly_eligible_for_yearly
    GROUP BY 1, 2, 3, 4
),

-- Select hourly records between 6mo and 1yr old, eligible for monthly aggregation
hourly_eligible_for_monthly AS (
    SELECT
        id,
        cluster,
        timestamp, -- Original timestamp for grouping
        sum as sum_val,
        max as max_val,
        min as min_val,
        avg as avg_val,
        mins,
        record_count
    FROM {{ this }} -- Read from target table itself
    WHERE aggregation_level = 'hourly'
      AND timestamp < '{{ six_months_ago }}'::timestamp
      AND timestamp >= '{{ one_year_ago }}'::timestamp
),

-- Aggregate eligible hourly records -> monthly
monthly_agg AS (
    SELECT
        id,
        cluster,
        'monthly' as aggregation_level,
        date_trunc('month', timestamp) as timestamp_bucket,
        -- Recalculate AVG, aggregate others including mins
        SUM(sum_val) / NULLIF(SUM(record_count), 0) as avg_value,
        SUM(sum_val) as sum_value,
        MIN(min_val) as min_value,
        MAX(max_val) as max_value,
        SUM(mins) as mins, -- Sum the occupied counts from hourly records
        SUM(record_count) as record_count
    FROM hourly_eligible_for_monthly
    GROUP BY 1, 2, 3, 4
)
{% endif %} -- End of incremental-only compaction logic

-- === New Data Aggregation Logic ===
,
-- Aggregate NEW raw data to HOURLY (data < 6 months old)
new_hourly_agg AS (
    SELECT
        id, -- Should be 'peopleCount'
        cluster,
        'hourly' as aggregation_level,
        time_bucket('1 hour', timestamp_utc) as timestamp_bucket,
        avg(value) as avg_value,
        sum(value) as sum_value,
        max(value) as max_value,
        min(value) as min_value,
        sum(occupied_flag) as mins, -- Sum the flags for occupied intervals in the hour
        count(*) as record_count
    FROM raw_data_filtered
    WHERE timestamp_utc >= '{{ six_months_ago }}'::timestamp
    GROUP BY 1, 2, 3, 4
),

-- Aggregate NEW raw data to MONTHLY (data between 6 months and 1 year old)
new_monthly_agg AS (
    SELECT
        id,
        cluster,
        'monthly' as aggregation_level,
        date_trunc('month', timestamp_utc) as timestamp_bucket,
        avg(value) as avg_value,
        sum(value) as sum_value,
        max(value) as max_value,
        min(value) as min_value,
        sum(occupied_flag) as mins,
        count(*) as record_count
    FROM raw_data_filtered
    WHERE timestamp_utc >= '{{ one_year_ago }}'::timestamp
      AND timestamp_utc < '{{ six_months_ago }}'::timestamp
    GROUP BY 1, 2, 3, 4
),

-- Aggregate NEW raw data to YEARLY (data > 1 year old)
new_yearly_agg AS (
    SELECT
        id,
        cluster,
        'yearly' as aggregation_level,
        date_trunc('year', timestamp_utc) as timestamp_bucket,
        avg(value) as avg_value,
        sum(value) as sum_value,
        max(value) as max_value,
        min(value) as min_value,
        sum(occupied_flag) as mins,
        count(*) as record_count
    FROM raw_data_filtered
    WHERE timestamp_utc < '{{ one_year_ago }}'::timestamp
    GROUP BY 1, 2, 3, 4
),

-- === Combine all data sources for this run ===
unioned_data AS (
    -- Data aggregated from NEW raw data
    SELECT id, cluster, aggregation_level, timestamp_bucket, avg_value, sum_value, max_value, min_value, mins, record_count FROM new_hourly_agg
    UNION ALL
    SELECT id, cluster, aggregation_level, timestamp_bucket, avg_value, sum_value, max_value, min_value, mins, record_count FROM new_monthly_agg
    UNION ALL
    SELECT id, cluster, aggregation_level, timestamp_bucket, avg_value, sum_value, max_value, min_value, mins, record_count FROM new_yearly_agg

    -- Add data aggregated from EXISTING data (compaction) - Incremental runs only
    {% if is_incremental() %}
    UNION ALL
    SELECT id, cluster, aggregation_level, timestamp_bucket, avg_value, sum_value, max_value, min_value, mins, record_count FROM monthly_agg -- compacted hourly -> monthly
    UNION ALL
    SELECT id, cluster, aggregation_level, timestamp_bucket, avg_value, sum_value, max_value, min_value, mins, record_count FROM yearly_agg -- compacted monthly -> yearly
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
        ud.mins, -- Occupied interval count
        ud.record_count,
        ud.cluster,
        ud.timestamp_bucket as timestamp, -- Final timestamp column name

        -- Common Date/Time Attributes
        ud.timestamp_bucket::DATE as "timestampDate",
        date_part('year', ud.timestamp_bucket)::int as "timestampYear",
        trim(to_char(ud.timestamp_bucket, 'Month'))::text as "timestampMonthName",
        date_part('month', ud.timestamp_bucket)::int as "timestampMonth",
        TO_CHAR(ud.timestamp_bucket, 'Mon-YYYY') as "MMYYYY", -- VergeSense specific format

        -- Granularity-Specific Attributes (NULL if not hourly)
        CASE WHEN ud.aggregation_level = 'hourly' THEN date_part('hour', ud.timestamp_bucket)::int ELSE NULL END as "timestampHour",
        CASE WHEN ud.aggregation_level = 'hourly' THEN trim(to_char(ud.timestamp_bucket, 'Day'))::text ELSE NULL END as "timestampDayOfWeekName",
        CASE WHEN ud.aggregation_level = 'hourly' THEN date_part('dow', ud.timestamp_bucket)::int ELSE NULL END as "timestampDayOfWeek",

        -- Hourly Specific Flags (NULL if not hourly)
        CASE
            WHEN ud.aggregation_level = 'hourly' AND ud.timestamp_bucket::DATE = current_date THEN 'Today'
            WHEN ud.aggregation_level = 'hourly' AND ud.timestamp_bucket::DATE = current_date - interval '1 day' THEN 'Yesterday'
            ELSE 'NA'
        END AS "Today",
        CASE
            WHEN ud.aggregation_level = 'hourly' AND date_part('hour', ud.timestamp_bucket) >= 9 AND date_part('hour', ud.timestamp_bucket) <= 17 THEN 'Working Hours'
            WHEN ud.aggregation_level = 'hourly' THEN 'Off Hours'
            ELSE 'NA'
        END AS "Working Hours",

        -- Join for Zone Info - Select specific columns needed from pb_zones
        pz."Floor",
        pz."Floor#",
        pz."Building" as "BuildingName",
        pz."Room Type",
        pz."room" as "zone_name",
        pz.capacity as "Capacity",
        pz.svp_occpln,

        'vergesense' as vendorname

    FROM
        unioned_data ud
    -- Specific join conditions for VergeSense occupancy data
    LEFT JOIN {{ ref('pb_zones') }} pz
        ON pz.external_id = ud.cluster
        AND pz.bldgcode = 'NGHB' -- Specific building code, adjust if needed
        AND pz.subsystem = 'occupancy' -- Specific subsystem
)

SELECT * FROM final_result