{{
    config(
        materialized='incremental',
        unique_key=['"workorderRefNum"'],
        strategy='delete+insert',
        indexes=[
            {'columns': ['"requestDate"'], 'type': 'btree'},
            {'columns': ['"dateCompleted"'], 'type': 'btree'},
            {'columns': ['"dateClosed"'], 'type': 'btree'}
        ],
        tags=['sk_workorders'], 
        pre_hook = "{% if is_incremental() %} Delete from insights_workorders_sk where last_updated > current_timestamp - interval '1 day' {% endif %}"
    )
}}


{% set alert_check_query %}
    select 1 from {{ source('sickkids_prod', 'work_order_alert_relationship') }} limit 1
{% endset %}
{% set alert_check_result = run_query(alert_check_query) %}

WITH work_order_base AS (
    SELECT 
        wot.*,
        z.zone_name,
        zp.property_value AS floor_raw,
        c.external_id AS device_id,
        ev.name AS vendor_name
    FROM {{ source('sickkids_prod', 'work_order_ticket') }} wot
    LEFT JOIN {{ source('sickkids_prod', 'zone') }} z 
        ON wot.zone_id = z.zone_id
    LEFT JOIN {{ source('sickkids_prod', 'zone_property') }} zp 
        ON z.zone_id = zp.zone_id 
        AND zp.zone_property_type = 27
    LEFT JOIN {{ source('sickkids_prod', 'work_order_alert_relationship') }} woar 
        ON wot.id = woar.work_order_id
    LEFT JOIN {{ source('sickkids_prod', 'cluster_alert') }} ca 
        ON woar.alert_id = ca.id
    LEFT JOIN {{ source('sickkids_prod', 'cluster') }} c 
        ON ca.cluster_id = c.cluster_id

    LEFT JOIN {{ source('sickkids_prod', 'enum_vendor') }} ev 
        ON wot.vendor = ev.id

    {% if is_incremental() %}
    WHERE wot.last_updated > (SELECT max(last_updated) FROM {{ this }})
    {% endif %}
)

SELECT
    'Work Orders'::text AS subsystem,
    vendor_name AS vendor,
    external_id AS "workorderRefNum",
    CASE
        WHEN floor_raw = 'B1' THEN -1
        WHEN floor_raw = 'B2' THEN -2
        WHEN floor_raw = 'PH' THEN 23
        WHEN floor_raw = 'PHU' THEN 24
        ELSE floor_raw::integer
    END AS floor,
    zone_name AS "roomName",
    last_updated,
 
    device_id AS "deviceID",

    created AS "requestDate",
    due_date AS "dueDate",
    date_completed AS "dateCompleted",
    date_closed AS "dateClosed",
    'PSC' AS "buildingName",
    description,
    type AS category,
    status as "statusValue",
    CASE
        WHEN user_id = 'TW Platform' THEN user_id
        ELSE 'Archibus Platform'
    END AS "creationSource",
    priority,
    EXTRACT(YEAR FROM due_date::timestamp) AS "dueDate_y",
    EXTRACT(YEAR FROM created::timestamp) AS "openDate_y",
    EXTRACT(YEAR FROM date_closed::timestamp) AS "closeDate_y",
    DATE_TRUNC('month', due_date::date)::date as "dueDate_ym",
    DATE_TRUNC('month', created::date)::date as "openDate_ym",
    DATE_TRUNC('month', date_closed::date)::date as "closeDate_ym",
    due_date::date AS "dueDate_ymd",
    created::date AS "openDate_ymd",
    date_closed::date AS "closeDate_ymd",
    to_char(due_date, 'Day') AS "dueDate_DayOfWeek",
    CASE 
        WHEN date_closed is null THEN (due_date::date - CURRENT_DATE)::integer
        ELSE null
    END as "Days_Till_Due",
    CASE
        WHEN date_completed is null THEN null 
        ELSE (date_completed::date - created::date)::integer
    END as "Days_To_Complete",
    CASE 
        WHEN date_closed is null THEN null
        ELSE (date_closed::date - created::date)::integer
    END as "Days_To_Close",
    CASE 
        WHEN status = 'Under Process' THEN 'Under Process'
        WHEN status IN ('S', 'HP', 'HA', 'HL') THEN 'Delayed'
        WHEN status = 'Can' THEN 'Canceled'
        WHEN status IN ('Clo', 'Rej') THEN 'Closed'
        WHEN status = 'R' THEN 'Open'
        WHEN status IN ('Rev', 'A', 'AA', 'I') THEN 'In Progress'
        WHEN status = 'Com' THEN 'Completed'
        ELSE ''
    END AS "statusDisplay",
    CONCAT(
        CASE 
            WHEN status = 'Under Process' THEN 'Under Process'
            WHEN status IN ('S', 'HP', 'HA', 'HL') THEN 'Delayed'
            WHEN status = 'Can' THEN 'Canceled'
            WHEN status IN ('Clo', 'Rej') THEN 'Closed'
            WHEN status = 'R' THEN 'Open'
            WHEN status IN ('Rev', 'A', 'AA', 'I') THEN 'In Progress'
            WHEN status = 'Com' THEN 'Completed'
            ELSE ''
        END,
        CASE 
            WHEN due_date IS NULL THEN ''
            WHEN date_closed > due_date THEN ' - Over Due'
            ELSE ''
        END
    ) AS status
FROM work_order_base