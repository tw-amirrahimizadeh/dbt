{{config(
    materialized = 'incremental', 
    tags = ['lutron_montly'],
    post_hook = [
        "DELETE FROM {{ ref('insights_lutron') }} WHERE aggregation_level = 'hourly' AND timestamp < (select date_trunc('month', current_date - interval '6 month'));",
        "DELETE FROM {{ ref('insights_lutron') }} WHERE aggregation_level = 'monthly' AND timestamp < (select date_trunc('year', current_date - interval '1 year'));"
    ]
    
)}}


WITH monthly_eligible_for_yearly AS (
    SELECT
        id,
        cluster,
        timestamp, -- Original timestamp for grouping
        -- Important: Assumes these columns exist in {{ this }}
        sum as sum_val,
        max as max_val,
        min as min_val,
        record_count
    FROM {{ ref('insights_lutron') }} -- Read from target table itself
    WHERE aggregation_level = 'monthly'
      AND timestamp < '{{timeline('year')}}'::timestamp
),


yearly_agg AS (
    SELECT
        id,
        cluster,
        'yearly' as aggregation_level,
        date_trunc('year', timestamp) as timestamp_bucket,
        -- Use consistent aliases for UNION later
        SUM(sum_val) / NULLIF(SUM(record_count), 0) as avg_value,
        SUM(sum_val) as sum_value,
        MIN(min_val) as min_value,
        MAX(max_val) as max_value,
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
        record_count
    FROM {{ ref('insights_lutron') }} -- Read from target table itself
    WHERE aggregation_level = 'hourly'
      AND timestamp < '{{timeline("month")}}'::timestamp
      AND timestamp >= '{{timeline("year")}}'::timestamp -- Don't re-aggregate >1yr old hourly data here
),

-- Aggregate eligible hourly records -> monthly
monthly_agg AS (
    SELECT
        id,
        cluster,
        'monthly' as aggregation_level,
        date_trunc('month', timestamp) as timestamp_bucket,
        -- Use consistent aliases for UNION later
        SUM(sum_val) / NULLIF(SUM(record_count), 0) as avg_value,
        SUM(sum_val) as sum_value,
        MIN(min_val) as min_value,
        MAX(max_val) as max_value,
        SUM(record_count) as record_count
    FROM hourly_eligible_for_monthly
    GROUP BY 1, 2, 3, 4
),

unioned_data AS (

    SELECT * FROM monthly_agg
    UNION ALL
    SELECT * FROM yearly_agg
),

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
        ud.timestamp_bucket::date as "MMYYDate", -- Lutron specific format, -- Lutron specific format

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