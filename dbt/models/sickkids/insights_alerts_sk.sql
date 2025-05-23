{{
    config(
        materialized='materialized_view',
        unique_key=['timestamp', 'subsystem', 'vendor', 'roomName'],
        tags=['sk_alerts']
    )
}}

{% set min_date = "2024-01-01" %}

WITH current_alerts AS (
    SELECT 
        c.subsystem,
        ca.source as vendor,
        ac.message as category,
        ca.value,
        eap.name as priority_name,
        apm.message as priority_message,
        'PSC' as "buildingName",
        z.zone_name as "roomName",
        CAST(zp.property_value as integer) as floor,
        ca.start_time as "timestamp",
        EXTRACT(YEAR FROM ca.start_time::timestamp) AS timestamp_y,
        DATE_TRUNC('month', ca.start_time::date)::date as timestamp_ym,
        ca.start_time::date AS timestamp_ymd,
        to_char(ca.start_time, 'Day') AS timestamp_weekday,
        EXTRACT(HOUR FROM ca.start_time::timestamp) AS "hour",
        CASE 
            WHEN z.zone_name IS NULL THEN 'Cloud'
            ELSE 'Local'
        END AS cloud_local,
        substring(s.description from position('(' in s.description) + 1 
                 for position(')' in s.description) - position('(' in s.description) - 1) 
        as system_description,
        CONCAT(
            substring(s.description from position('(' in s.description) + 1 
                     for position(')' in s.description) - position('(' in s.description) - 1),
            ' - ',
            CASE WHEN z.zone_name IS NULL THEN 'Cloud' ELSE 'Local' END
        ) as system_cloud_local,
        lead(ca.start_time) over (partition by ca.source  order by ca.start_time desc) as LastFault,
        ca.end_time as "endTime" 

    FROM {{ source('sickkids_prod', 'cluster_alert') }} ca
    LEFT JOIN {{ source('sickkids_prod', 'cluster') }} c
        ON ca.cluster_id = c.cluster_id
    LEFT JOIN {{ source('sickkids_prod', 'alert_priority_message') }} apm
        ON ca.priority_message_id = apm.id
    LEFT JOIN {{ source('sickkids_prod', 'alert_category') }} ac
        ON apm.category_id = ac.id
    LEFT JOIN {{ source('sickkids_prod', 'enum_alert_priority') }} eap
        ON apm.priority_id = eap.id
    LEFT JOIN {{ source('sickkids_prod', 'cluster_relationship') }} cr
        ON c.cluster_id = cr.cluster_id
    LEFT JOIN {{ source('sickkids_prod', 'zone') }} z
        ON cr.zone_id = z.zone_id
    LEFT JOIN {{ source('sickkids_prod', 'zone_property') }} zp
        ON z.zone_id = zp.zone_id 
        AND zp.zone_property_type = 27
    LEFT JOIN {{ source('sickkids_prod', 'subsystem') }} s 
        ON ca.source = s.id
    WHERE ca.start_time >= '{{ min_date }}'
),

historical_alerts AS (
    SELECT 
        c.subsystem,
        cah.source as vendor,
        ac.message as category,
        cah.value,
        eap.name as priority_name,
        apm.message as priority_message,
        'PSC' as "buildingName",
        z.zone_name as "roomName",
        CAST(zp.property_value as integer) as floor,
        cah.start_time as "timestamp",
        EXTRACT(YEAR FROM cah.start_time::timestamp) AS timestamp_y,
        DATE_TRUNC('month', cah.start_time::date)::date as timestamp_ym,
        cah.start_time::date AS timestamp_ymd,
        to_char(cah.start_time, 'Day') AS timestamp_weekday,
        EXTRACT(HOUR FROM cah.start_time::timestamp) AS "hour",
        CASE 
            WHEN z.zone_name IS NULL THEN 'Cloud'
            ELSE 'Local'
        END AS cloud_local,
        substring(s.description from position('(' in s.description) + 1 
                 for position(')' in s.description) - position('(' in s.description) - 1) 
        as system_description,
        CONCAT(
            substring(s.description from position('(' in s.description) + 1 
                     for position(')' in s.description) - position('(' in s.description) - 1),
            ' - ',
            CASE WHEN z.zone_name IS NULL THEN 'Cloud' ELSE 'Local' END
        ) as system_cloud_local,
        lead(cah.start_time) over (partition by cah.source  order by cah.start_time desc) as LastFault,
        cah.end_time as "endTime"
    FROM {{ source('sickkids_prod', 'cluster_alert_history') }} cah
    LEFT JOIN {{ source('sickkids_prod', 'cluster') }} c
        ON cah.cluster_id = c.cluster_id
    LEFT JOIN {{ source('sickkids_prod', 'alert_priority_message') }} apm
        ON cah.priority_message_id = apm.id
    LEFT JOIN {{ source('sickkids_prod', 'alert_category') }} ac
        ON apm.category_id = ac.id
    LEFT JOIN {{ source('sickkids_prod', 'enum_alert_priority') }} eap
        ON apm.priority_id = eap.id
    LEFT JOIN {{ source('sickkids_prod', 'cluster_relationship') }} cr
        ON c.cluster_id = cr.cluster_id
    LEFT JOIN {{ source('sickkids_prod', 'zone') }} z
        ON cr.zone_id = z.zone_id
    LEFT JOIN {{ source('sickkids_prod', 'zone_property') }} zp
        ON z.zone_id = zp.zone_id 
        AND zp.zone_property_type = 27
    LEFT JOIN {{ source('sickkids_prod', 'subsystem') }} s 
        ON cah.source = s.id
    WHERE cah.start_time >= '{{ min_date }}'
    {% if is_incremental() %}
        AND cah.start_time > (SELECT max(timestamp) FROM {{ this }})
    {% endif %}
)

SELECT *, case 
            when LastFault is null then null  
            else extract (epoch from (timestamp - LastFault)) / 86400::int
            end as "betweenFaults"
FROM current_alerts
UNION ALL
SELECT *,case 
            when LastFault is null then null  
            else extract (epoch from (timestamp - LastFault))/ 86400 ::int
        end as "betweenFaults" 
FROM historical_alerts