{{
config(
    materialized = 'materialized_view',
    tags = ['room-release'],
    enabled = true,
    on_configuration_change = 'apply',
    indexex = [{'type':'btree', 'columns':['timestamp']}]
)

}}


with room_release as (

 SELECT  payload->0->>'status' as status, payload->0->>'meetingId' as meeting_id, payload->0->>'description' as description, 
 'room-release' as vendor, date_part('month', timestamp) as month, 
 date_part('year', timestamp) as year, date_part('dow', timestamp) as dow, 
 trim(to_char(timestamp, 'Month'))::text as "timestampMonthName",  trim(to_char(timestamp, 'Day'))::text as "timestampWeekDayName",
   to_char(timestamp::DATE, 'Mon YYYY') as "MMYYDate", timestamp
 
      from
        {{source('raw_data_prod', 'audit')}}
        WHERE subsystem = 'room-release'
        AND "timestamp" > '2023-01-01'
        order by timestamp desc

)

select * from room_release
