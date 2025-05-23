{{
    config(
        materialized = 'materialized_view',  
        tags=['sk_zones']
    )
}}

WITH zone_base AS (
    SELECT 
        z.zone_id,
        z.zone_name,
        z.zone_type,
        zr.related_zone_id
    FROM {{ source('sickkids_prod', 'zone') }} z
    JOIN {{ source('sickkids_prod', 'zone_relationship') }} zr 
        ON z.zone_id = zr.zone_id
),

floor_info AS (
    SELECT 
        z1.zone_id as related_zone_id,
        zp.property_value as floor_value
    FROM {{ source('sickkids_prod', 'zone') }} z1
    JOIN {{ source('sickkids_prod', 'zone_property') }} zp 
        ON z1.zone_id = zp.zone_id 
        AND zp.zone_property_type = 27
    WHERE z1.zone_type = 105
),

room_properties AS (
    SELECT 
        zone_id,
        MAX(CASE WHEN zone_property_type = 11 THEN property_value END) as capacity,
        MAX(CASE WHEN zone_property_type = 45 THEN property_value END) as size
    FROM {{ source('sickkids_prod', 'zone_property') }}
    WHERE zone_property_type IN (11, 45)
    GROUP BY zone_id
)

SELECT 
    max(zb.zone_name) AS "roomName",
    max('PSC'::text) AS "buildingName",
    max(fi.floor_value::integer) AS floor,
    max(ezt.name) AS "roomType",
    max(rp.capacity) AS "roomCapacity",
    max(rp.size) AS "roomSize"
FROM zone_base zb
LEFT JOIN {{ source('sickkids_prod', 'enum_zone_type') }} ezt 
    ON zb.zone_type = ezt.id
LEFT JOIN floor_info fi 
    ON zb.related_zone_id = fi.related_zone_id
LEFT JOIN room_properties rp 
    ON zb.zone_id = rp.zone_id
GROUP BY zb.zone_id