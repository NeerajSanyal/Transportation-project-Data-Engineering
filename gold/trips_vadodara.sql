create or replace view transportation.gold.fact_trips_vadodara
as(
    select * from transportation.gold.fact_trips where city_id='GJ02'
);