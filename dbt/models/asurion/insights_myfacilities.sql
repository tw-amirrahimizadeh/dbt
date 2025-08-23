{{ config(
    materialized = 'materialized_view',
    tags = ['myfacilities']
) }} 

WITH parsed_data AS (

            select
            timestamp at time zone 'America/Chicago' as timestamp,
            (
                jsonb_populate_recordset(null :: servicetickets, payload :: jsonb)
            ).*
        from

            {{ source('raw_data_prod', 'audit') }}

            
            where subsystem = 'workOrderInProgressServiceAudit' or 
            subsystem = 'workOrderHistoricalServiceAudit'
            
            ),
            
grouped_data as (

	select *, row_number() over (partition by "REQNO", "REQFORID", "ROOMFOR" order by timestamp desc ) as row_num
								
	from parsed_data
	where "PROBLEM" ~ ('(.*test test test.*) | (.*disregard.*) | (.*ignore.*) | (.*#test#.*)') or 
	"ACTION" !~ ('(.*test test test.*) | (.*disregard.*) | (.*ignore.*) | (.*#test#.*)')
	and ("CATEGORY" != 'AV          ')

),

MF as (   

select "REQNO", "ACTION", "PROBLEM", "ACTIVITY", "BLDGCODE", 
		"CATEGORY", "PRIORITY", "REQFORID",                      
   CASE 

    WHEN "STATUS" IN ('P', 'Reopen', 'A', 'F', 'O') THEN 'Open'
    WHEN "STATUS" IN ('R', 'C', 'Q') THEN 'Closed'
    WHEN "STATUS" = 'H' THEN 'On-Hold'
    WHEN "STATUS" = 'X' THEN 'Cancelled'
    WHEN "STATUS" = 'Z' THEN 'Dispatched'
    ELSE CONCAT('Others - ', "STATUS")

END AS "STATUS",

    NULLIF("DUEDATE", 'null')::timestamp as "DUEDATE", "ROOMFOR", NULLIF("DATERCVD", 'null')::timestamp as "DATERCVD", 
    NULLIF("COMPLDATE", 'null')::timestamp as "COMPLDATE", timestamp, 'MyFacilities' as vendor

    from grouped_data

    where row_num=1 and "ROOMFOR" like '%NGHB%'),

corrigo AS (
  SELECT * FROM audit WHERE vendor = 'JLL-Corrigo'
),
clean_corrigo AS (
  SELECT
    a.*,
    trim(a.payload->>'sla') AS raw_sla,
    regexp_replace(lower(trim(a.payload->>'sla')),
                   '\b([ap])\s*\.?\s*m\.?\b', '\1m', 'gi') AS sla_norm
  FROM corrigo a
),
workorders AS (
  SELECT
    a.payload->>'id'                        AS "REQNO",
    NULL                                    AS "ACTION",
    a.payload->>'issueDescription'          AS "PROBLEM",
    a.payload->>'subCategory'               AS "ACTIVITY",
    a.payload->>'buildingCode'              AS "BLDGCODE",
    a.payload->>'category'                  AS "CATEGORY",
    a.payload->>'priority'                  AS "PRIORITY",
    NULL                                    AS "REQFORID",
    a.payload->>'status'                    AS "STATUS",

    CASE
      WHEN NULLIF(raw_sla,'') IS NULL THEN NULL
      WHEN sla_norm ~ '(am|pm)\s*$' THEN
        CASE WHEN split_part(sla_norm,'/',1)::int > 12
             THEN to_timestamp(upper(sla_norm), 'DD/MM/YYYY FMHH12:MI AM')
             ELSE to_timestamp(upper(sla_norm), 'MM/DD/YYYY FMHH12:MI AM')
        END
      ELSE
        CASE WHEN split_part(sla_norm,'/',1)::int > 12
             THEN to_timestamp(sla_norm, 'DD/MM/YYYY HH24:MI')
             ELSE to_timestamp(sla_norm, 'MM/DD/YYYY HH24:MI')
        END
    END                                      AS "DUEDATE",

    a.payload->>'zone'                       AS "ROOMFOR",
    (a.payload->>'creationDate')::timestamp  AS "DATERCVD",
    (a.payload->>'lastUpdated')::timestamp   AS "COMPLDATE",
    a."timestamp"                            AS "INGESTED_AT",
    'Corrigo'                                AS "VENDOR"
  FROM clean_corrigo a
),
deduplicated_corrigo  AS (
  SELECT
    "REQNO","ACTION","PROBLEM","ACTIVITY","BLDGCODE","CATEGORY","PRIORITY",
    "REQFORID","STATUS","DUEDATE","ROOMFOR","DATERCVD","COMPLDATE","INGESTED_AT","VENDOR",
    row_number() over (partition by "REQNO","ROOMFOR" order by "INGESTED_AT" desc) AS rn
  FROM workorders
),

-- === FINAL UNION: explicit column list, same order/types ===
CR as (SELECT
  "REQNO","ACTION","PROBLEM","ACTIVITY","BLDGCODE","CATEGORY","PRIORITY",
  "REQFORID","STATUS","DUEDATE","ROOMFOR","DATERCVD","COMPLDATE","INGESTED_AT","VENDOR"
FROM deduplicated_corrigo
WHERE rn = 1)

select * from MF 
union all 
select * from CR 