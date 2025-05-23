{{ config(
    materialized = 'materialized_view',
    tags = ['msgraph']
) }} 

WITH release AS
(
        SELECT *
        FROM audit
        WHERE subsystem = 'room-release'
        AND payload->0->>'status' = 'emailSent'
        AND "timestamp" > '2023-01-01'
), emails AS
(
        SELECT  to_char(timestamp at time zone 'America/Chicago','Mon YYYY') AS timestamp
               ,COUNT(*)                                                     AS cnt
        FROM release
        GROUP BY  to_char(timestamp at time zone 'America/Chicago','Mon YYYY')
), historical_reservations AS
(
        SELECT  ROW_NUMBER() over( PARTITION BY r.id ORDER BY  r.start_time DESC ) AS rn
               ,r.id
               ,array_length(guests_id,1)                                          AS number_of_guest
               ,COALESCE(z."Floor",'NA')                                           AS "Floor"
               ,COALESCE(z."Floor#",'NA')                                          AS "Floor#"
               ,COALESCE(z."Building",'NA')                                        AS "BuildingName"
               ,z.room                                                             AS zone_name
               ,da.capacity                                                        AS "Capacity"
               ,da.type_name                                                       AS "TypeName"
               ,r.online_meeting_provider
               ,r.subject
               ,r.start_time at time zone 'UTC' at time zone 'America/Chicago' start_time
               ,r.end_time at time zone 'UTC' at time zone 'America/Chicago' end_time
               ,r.status
               ,r.recurring_id
               ,r.external_id
               ,eb.details
               ,ea.timestamp 
               ,ea.cnt
        FROM {{ source
	('raw_data_uat', 'reservation_history') }} r
        LEFT JOIN {{ ref
	('pb_zones') }} z
        ON (z.zone_id = r.zone_id)
        LEFT JOIN enum_booking_action eb
        ON (eb.id = r.status)
        LEFT JOIN insights_ioffice_roominfo da
        ON (da.name = z.room)
        LEFT JOIN emails ea
        ON (ea.timestamp = to_char(r.start_time, 'Mon YYYY'))
        WHERE r.zone_id is not null
        AND subject not ilike '%test%'
        AND r.start_time > '2024-01-01'
), parsed_dates AS
(
        SELECT  *
               ,start_time :: DATE                                                                               AS "StartTimeDate"
               ,trim(to_char(start_time,'Day')) :: text                                                          AS "StartTimeDayOfWeekName"
               ,trim(to_char(start_time,'Month')) :: text                                                        AS "StartTimeMonthName"
               ,date_part('dow',start_time) :: int                                                               AS "StartTimeDayOfWeek"
               ,date_part('year',start_time) :: int                                                              AS "StartTimeYear"
               ,date_part('month',start_time) :: int                                                             AS "StartTimeMonth"
               ,date_part('hour',start_time) :: int                                                              AS "StartTimeHour"
           ,to_date(trim(to_char(start_time,'Mon yyyy')),'Mon yyyy')                                         AS "MMYYEventDate"
           ,CASE WHEN date_part('hour',start_time) BETWEEN 8 AND 9 THEN 'Early Morning (8-10AM)'
                 WHEN date_part('hour',start_time) BETWEEN 10 AND 11 THEN 'Late Morning (10-12)'
                 WHEN date_part('hour',start_time) BETWEEN 12 AND 12 THEN 'Lunch (12-1PM)'
                 WHEN date_part('hour',start_time) BETWEEN 13 AND 14 THEN 'Early Afternoon (1-3pm)'
                 WHEN date_part('hour',start_time) BETWEEN 15 AND 16 THEN 'Late Afternoon (3-5pm)'
                 WHEN date_part('hour',start_time) BETWEEN 17 AND 22 THEN 'Evening (5-10pm)'
                 ELSE 'Other'
            END AS "hour_binned"
           ,CASE WHEN date_part('hour',start_time) BETWEEN 8 AND 9 THEN 1
                 WHEN date_part('hour',start_time) BETWEEN 10 AND 11 THEN 2
                 WHEN date_part('hour',start_time) BETWEEN 12 AND 12 THEN 3
                 WHEN date_part('hour',start_time) BETWEEN 13 AND 14 THEN 4
                 WHEN date_part('hour',start_time) BETWEEN 15 AND 16 THEN 5
                 WHEN date_part('hour',start_time) BETWEEN 17 AND 22 THEN 6
                 ELSE 7
            END AS "hour_binned_sort"
               ,CASE WHEN "Capacity" < 4 THEN '<4'
                 WHEN "Capacity" BETWEEN 6 AND 8 THEN '6&8'
                 WHEN "Capacity" BETWEEN 7 AND 9 THEN '7&9'
                 WHEN "Capacity" BETWEEN 10 AND 11 THEN '10-11'
                 WHEN "Capacity" = 12 THEN '12'
                 WHEN "Capacity" BETWEEN 13 AND 16 THEN '13-16'
                 WHEN "Capacity" >= 17 THEN '17+'
                 ELSE 'Other'
            END AS "Capacity_binned"
           ,CASE WHEN "Capacity" < 4 THEN 1
                 WHEN "Capacity" BETWEEN 6 AND 8 THEN 2
                 WHEN "Capacity" BETWEEN 7 AND 9 THEN 3
                 WHEN "Capacity" BETWEEN 10 AND 11 THEN 4
                 WHEN "Capacity" = 12 THEN 5
                 WHEN "Capacity" BETWEEN 13 AND 16 THEN 6
                 WHEN "Capacity" >= 17 THEN 7
                 ELSE 8
            END AS "Capacity_binned_sort"
               ,dense_rank() OVER (order by start_time :: DATE DESC)                                             AS day_order
               ,dense_rank() OVER (order by date_part('year',start_time) desc,date_part('month',start_time) DESC)AS month_order
               ,dense_rank() OVER (order by date_part('year',start_time) DESC)                                   AS year_order
        FROM historical_reservations
        WHERE rn = 1
), final_result AS
(
        SELECT  *
               ,"Capacity" - number_of_guest AS "Unused seats"
               ,EXTRACT(EPOCH
        FROM
        (end_time - start_time
        )) / 60 AS "Meeting Duration", CASE WHEN POSITION('cancelled' IN "details") > 0 THEN 'Cancelled' WHEN "Capacity" IS NULL THEN NULL WHEN "number_of_guest" > "Capacity" THEN 'Over-used' WHEN "number_of_guest" < "Capacity" - 2 THEN 'Under-used' ELSE 'Right-sized' END AS "Booking Size", CASE WHEN day_order <= 30 THEN 'Last 30 Days' Else 'NA' END AS "Last 30 Days", CASE WHEN day_order = 1 THEN 'Today' WHEN day_order = 2 THEN 'Yesterday' Else 'NA' END AS "Today", CASE WHEN year_order = 1 THEN 'YTD' Else 'NA' END AS "YearLabel", CASE WHEN month_order = 1 THEN 'Current Month' WHEN month_order = 2 THEN 'Previous Month' Else 'NA' END AS "Month_label", 'MSGRAPH' AS vendor
        FROM parsed_dates
),

reservation_occupancy as (

     SELECT 
        fr.id,
        fr.zone_name,
        fr.number_of_guest,
        fr."Floor",
        fr."Floor#",
        fr."BuildingName",
        fr."Capacity",
        fr."TypeName",
        fr.online_meeting_provider,
        fr.subject,
        fr.start_time,
        fr.end_time,
        fr.status,
        fr.recurring_id,
        fr.external_id,
        fr.details,
        fr.timestamp,
        fr.cnt,
        fr."StartTimeDate",
        fr."StartTimeDayOfWeekName",
        fr."StartTimeMonthName",
        fr."StartTimeDayOfWeek",
        fr."StartTimeYear",
        fr."StartTimeMonth",
        fr."StartTimeHour",
        fr."MMYYEventDate",
        fr."hour_binned",
        fr."hour_binned_sort",
        fr."Capacity_binned",
        fr."Capacity_binned_sort",
        fr.day_order,
        fr.month_order,
        fr.year_order,
        fr."Unused seats",
        fr."Meeting Duration",
        fr."Booking Size",
        fr."Last 30 Days",
        fr."Today",
        fr."YearLabel",
        fr."Month_label",
        fr.vendor,
        AVG(io.avg) as avg_occupancy,
        MAX(io.max) as peak_occupancy,
        MIN(io.min) as lowest_occupancy,
        COUNT(io.timestamp) as occupancy_hours,
        AVG(
            CASE 
                WHEN io.avg >= fr."Capacity" THEN 1
                ELSE (io.avg::numeric / NULLIF(fr."Capacity", 0))
            END
        ) as avg_capacity_utilization,
        AVG(
            CASE 
                WHEN io.avg >= fr.number_of_guest THEN 1
                ELSE (io.avg::numeric / NULLIF(fr.number_of_guest, 0))
            END
        ) as avg_attendance_percentage
    FROM final_result fr
    LEFT JOIN {{ref('insights_occupancy')}} io 
        ON io.zone_name = fr.zone_name 
        AND io.timestamp >= fr.start_time 
        AND io.timestamp < fr.end_time
    GROUP BY
        fr.id,
        fr.zone_name,
        fr.number_of_guest,
        fr."Floor",
        fr."Floor#",
        fr."BuildingName",
        fr."Capacity",
        fr."TypeName",
        fr.online_meeting_provider,
        fr.subject,
        fr.start_time,
        fr.end_time,
        fr.status,
        fr.recurring_id,
        fr.external_id,
        fr.details,
        fr.timestamp,
        fr.cnt,
        fr."StartTimeDate",
        fr."StartTimeDayOfWeekName",
        fr."StartTimeMonthName",
        fr."StartTimeDayOfWeek",
        fr."StartTimeYear",
        fr."StartTimeMonth",
        fr."StartTimeHour",
        fr."MMYYEventDate",
        fr."hour_binned",
        fr."hour_binned_sort",
        fr."Capacity_binned",
        fr."Capacity_binned_sort",
        fr.day_order,
        fr.month_order,
        fr.year_order,
        fr."Unused seats",
        fr."Meeting Duration",
        fr."Booking Size",
        fr."Last 30 Days",
        fr."Today",
        fr."YearLabel",
        fr."Month_label",
        fr.vendor
)
SELECT
    ro.*,
    CASE
        WHEN ro.occupancy_hours = 0 THEN 'No Occupancy Data'
        WHEN ro.avg_attendance_percentage >= 0.9 THEN 'Full Attendance'
        WHEN ro.avg_attendance_percentage >= 0.5 THEN 'Partial Attendance'
        WHEN ro.avg_attendance_percentage > 0 THEN 'Low Attendance'
        ELSE 'No Attendance'
    END as attendance_status,
    CASE
        WHEN ro.occupancy_hours = 0 THEN 'No Occupancy Data'
        WHEN ro.avg_capacity_utilization >= 0.9 THEN 'Fully Utilized'
        WHEN ro.avg_capacity_utilization >= 0.5 THEN 'Partially Utilized'
        WHEN ro.avg_capacity_utilization > 0 THEN 'Underutilized'
        ELSE 'Not Used'
    END as utilization_status,
    CASE
        WHEN ro.peak_occupancy > ro."Capacity" THEN 'Over Capacity'
        WHEN ro.peak_occupancy = ro."Capacity" THEN 'At Capacity'
        WHEN ro.peak_occupancy >= (ro."Capacity" * 0.8) THEN 'Near Capacity'
        ELSE 'Below Capacity'
    END as peak_usage_status
FROM reservation_occupancy ro;

