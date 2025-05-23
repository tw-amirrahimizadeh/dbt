{{
    config(
        materialized='incremental',
        unique_key=['id', 'timestamp', '"roomName"'],
        indexes=[
            {'columns': ['timestamp']},
            {'columns': ['"workOrderRefNum"']},
            {'columns': ['"roomName"', 'floor']}
        ],
        tags=['sk_faults']
    )
}}

WITH fdd_links AS (
    SELECT 
        SUBSTRING(
            id, 
            LENGTH(id) - POSITION('/' IN REVERSE(id)) + 2, 
            LENGTH(id)
        ) as id,
        url 
    FROM {{ source('sickkids_prod', 'phub_alert_link_v') }}
    WHERE name = 'CopperTree'
),

base_faults AS (
    SELECT 
        dff.id,
        dff.message,
        dff.severity,
        dff.last_fault,
        dff.fault_count,
        dff.cost_avoidance,
        dff.potential_savings,
        dff.timestamp,
        dff.external_id,
        c.subsystem as vendor,
        c.cluster_id,
        z.zone_name,
        zp.property_value as floor_value
    FROM {{ source('sickkids_prod', 'dti_fdd_fault') }} dff
    JOIN {{ source('sickkids_prod', 'cluster') }} c 
        ON dff.external_id = c.external_id::text
    JOIN {{ source('sickkids_prod', 'cluster_relationship') }} cr 
        ON c.cluster_id = cr.cluster_id
    JOIN {{ source('sickkids_prod', 'zone') }} z 
        ON cr.zone_id = z.zone_id
    JOIN {{ source('sickkids_prod', 'zone_property') }} zp 
        ON z.zone_id = zp.zone_id
        AND zp.zone_property_type = 27
    {% if is_incremental() %}
    WHERE dff.timestamp > (SELECT max(timestamp) FROM {{ this }})::timestamp - interval '1 day'
    {% endif %}
),

work_orders AS (
    SELECT 
        woar.alert_id,
        wot.external_id,
        wot.status,
        CASE 
            WHEN wot.status = 'Under Process' THEN 'Under Process'
            WHEN wot.status IN ('S', 'HP', 'HA', 'HL') THEN 'Delayed'
            WHEN wot.status = 'Can' THEN 'Canceled'
            WHEN wot.status IN ('Clo', 'Rej') THEN 'Closed'
            WHEN wot.status = 'R' THEN 'Open'
            WHEN wot.status IN ('Rev', 'A', 'AA', 'I') THEN 'In Progress'
            WHEN wot.status = 'Com' THEN 'Completed'
            ELSE ''
        END as ticket_status
    FROM {{ source('sickkids_prod', 'work_order_alert_relationship') }} woar
    LEFT JOIN {{ source('sickkids_prod', 'work_order_ticket') }} wot 
        ON woar.work_order_id = wot.id
)

SELECT 
    bf.id,
    'Fault detection'::text AS subsystem,
    bf.vendor,
    bf.message AS "faultMessage",
    bf.severity AS "faultSeverity",
    concat('Fault Severity: ', bf.severity) as "faultSeverityLong",
    bf.zone_name AS "roomName",
    'PSC'::text AS "buildingName",
    bf.floor_value::integer AS floor,
    CASE
        WHEN wo.external_id IS NOT NULL THEN 'Auto Generated'
        ELSE NULL
    END AS ticketgenerated,
    NULL::text AS "faultDiagnosis",
    bf.last_fault AS "lastWarning",
    bf.fault_count AS "numberofWarnings",
    bf.cost_avoidance AS "costAvoidance",
    bf.potential_savings AS "potentialSavings",
    wo.external_id AS "workOrderRefNum",
    bf.timestamp,
    bf.timestamp as timestamp_ymdh,
    EXTRACT(YEAR FROM bf.timestamp::timestamp) AS timestamp_y,
    DATE_TRUNC('month', bf.timestamp::date)::date AS timestamp_ym,
    bf.timestamp::date AS timestamp_ymd,
    to_char(bf.timestamp, 'Day') AS timestamp_weekday,
    wo.ticket_status as "Ticket Status",
    fl.url as url_link
FROM base_faults bf
LEFT JOIN work_orders wo 
    ON concat('alert/fdd/', bf.id) = wo.alert_id
LEFT JOIN fdd_links fl 
    ON bf.id = fl.id