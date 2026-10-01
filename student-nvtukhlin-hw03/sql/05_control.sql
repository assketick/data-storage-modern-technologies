drop table if exists staging_control;

create table staging_control (
    time text, latitude text, longitude text, depth text, mag text, magtype text,
    nst text, gap text, dmin text, rms text, net text, id text, updated text,
    place text, type text, horizontalerror text, deptherror text, magerror text,
    magnst text, status text, locationsource text, magsource text
);

copy staging_control from '/data/control/usgs_20250303_20250306.csv' with (format csv, header true);

drop table if exists analytics.earthquakes_control;

create table analytics.earthquakes_control as
select
    id as event_id,
    time::timestamptz as event_ts,
    (time::timestamptz at time zone 'UTC')::date as event_date,
    net,
    mag::numeric(4,2) as magnitude,
    magtype as mag_type,
    nullif(depth, '')::numeric(7,3) as depth_km,
    latitude::numeric(8,5) as latitude,
    longitude::numeric(9,5) as longitude,
    place,
    status
from staging_control
where type = 'earthquake';

drop table staging_control;

select net, count(*) as events, round(avg(magnitude), 2) as avg_mag, max(magnitude) as max_mag
from analytics.earthquakes_control
group by net
order by events desc;
