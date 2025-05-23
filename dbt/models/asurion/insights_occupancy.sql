{{ config(
    materialized = 'incremental',
    unique_key = ['timestamp', 'cluster'], 
    strategy = 'delete+insert',
    indexes = [{'columns': ['timestamp'],
    'type': 'btree' } ], tags = ['vergesense']
) }} 

{% set max_time_query = run_query("select timestamp - interval '2 days' from insights_lutron order by timestamp desc limit 1") %}
{% if max_time_query %}
  {% set max_time = max_time_query.columns[0].values()[0] %}
{% else %}
  {% set max_time = "1970-01-01" %}
{% endif %}


WITH filtered_metric AS (
    SELECT
        id,
        cluster,
        value,
        (timestamp AT TIME ZONE 'America/Chicago')::timestamp as timestamp_utc 
    FROM {{source('raw_data_prod', 'metric')}}
    WHERE id = 'peopleCount'  
    {% if is_incremental() %}
        AND (timestamp at time zone 'America/Chicago') > '{{ max_time }}'::timestamp - interval '2 days'
    {% elif should_full_refresh() %}
        And timestamp >= '2023-01-01'      
    {% endif %}
),

 new_hourly_agg AS (
    SELECT 
        'peopleCount' as id,
        'hourly' as aggregation_level,
        cluster,
        time_bucket('1 hour', timestamp_utc) as timestamp,
        timestamp_utc::DATE as timestamp_date,
        date_part('hour', timestamp_utc)::int as hour,
        date_part('dow', timestamp_utc)::int as dow,
        date_part('year', timestamp_utc)::int as yr,
        date_part('month', timestamp_utc)::int as mnth,
        avg(value) as avg,
        sum(value) as sum,
        max(value) as max,
        min(value) as min,
        sum(CASE WHEN value > 0 THEN 1 ELSE 0 END ) as mins,
        count(*) as record_count
        
    FROM filtered_metric
    WHERE timestamp_utc >= '{{timeline('month')}}'::timestamp
    GROUP BY 
        1,2,3,4,5,6,7,8,9
),

{% if flags.FULL_REFRESH %}

 new_monthly_agg AS (
    SELECT 
        'peopleCount' as id,
        'monthly' as aggregation_level,
        cluster,
        date_trunc('month', timestamp_utc) as timestamp,
        timestamp_utc::DATE as timestamp_date,
        date_part('hour', timestamp_utc)::int as hour,
        date_part('dow', timestamp_utc)::int as dow,
        date_part('year', timestamp_utc)::int as yr,
        date_part('month', timestamp_utc)::int as mnth,
        avg(value) as avg,
        sum(value) as sum,
        max(value) as max,
        min(value) as min,
        sum(CASE WHEN value > 0 THEN 1 ELSE 0 END ) as mins,
        count(*) as record_count
        FROM filtered_metric
        WHERE timestamp_utc >= '{{timeline('year')}}'::timestamp
       AND timestamp_utc < '{{timeline('month')}}'::timestamp

    GROUP BY 
        1,2,3,4,5,6,7,8,9
),
new_yearly_agg AS (
    SELECT 
        'peopleCount' as id,
        'monthly' as aggregation_level,
        cluster,
        date_trunc('year', timestamp_utc) as timestamp,
        timestamp_utc::DATE as timestamp_date,
        date_part('hour', timestamp_utc)::int as hour,
        date_part('dow', timestamp_utc)::int as dow,
        date_part('year', timestamp_utc)::int as yr,
        date_part('month', timestamp_utc)::int as mnth,
        avg(value) as avg,
        sum(value) as sum,
        max(value) as max,
        min(value) as min,
        sum(CASE WHEN value > 0 THEN 1 ELSE 0 END ) as mins,
        count(*) as record_count
        FROM filtered_metric
        WHERE timestamp_utc < '{{timeline('year')}}'::timestamp
    GROUP BY 
        1,2,3,4,5,6,7,8,9
),

{% endif %}

unioned_data AS (
    -- Data aggregated from NEW raw data
    SELECT *, 
    dense_rank() OVER (ORDER BY timestamp_date DESC) as day_order FROM new_hourly_agg
    {% if flags.FULL_REFRESH %}
    UNION ALL
    SELECT *, NULL as day_order FROM new_monthly_agg
    UNION ALL
    SELECT *, NULL as day_order FROM new_yearly_agg
    {% endif %}
)



SELECT
    ad.id,
    ad.aggregation_level,
    ad.avg,
    ad.sum,
    ad.min,
    ad.max,
    ad.mins,
    ad.cluster,
    record_count,
    ad.timestamp,
    ad.timestamp_date as "timestampDate",
    trim(to_char(ad.timestamp, 'Day'))::text as "timestampDayOfWeekName",
    trim(to_char(ad.timestamp, 'Month'))::text as "timestampMonthName",
    ad.dow as "timestampDayOfWeek",
    ad.yr as "timestampYear",
    ad.mnth as "timestampMonth",
    ad.hour as "timestampHour",
    TO_CHAR(ad.timestamp, 'Mon-YYYY') as "MMYYYY",
    CASE 
        WHEN ad.day_order = 1 THEN 'Today'
        WHEN ad.day_order = 2 THEN 'Yesterday'
        ELSE 'NA'
    END AS "Today",
    CASE
        WHEN ad.hour BETWEEN 9 AND 17 THEN 'Working Hours'
        ELSE 'Off Hours'
    END AS "Working Hours",
    COALESCE(pz."Floor", 'Asurion') as "Floor",
    COALESCE(pz."Floor#", 'Asurion') as "Floor#",
    COALESCE(pz."Building", 'Asurion') as "BuildingName",
    COALESCE(pz."Room Type", 'Asurion') as "Room Type",
    COALESCE(pz."room", 'Asurion') as "zone_name",
    COALESCE(pz."capacity", 0) as "Capacity",
    pz.svp_occpln,
    'vergesense' as vendorname
FROM unioned_data ad
LEFT JOIN {{ref('pb_zones')}} pz 
    ON pz.external_id = ad.cluster 
    AND pz.subsystem = 'vergesense'

