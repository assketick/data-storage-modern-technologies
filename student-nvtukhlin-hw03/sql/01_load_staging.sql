drop table if exists staging_usgs;

create table staging_usgs (
    time text, latitude text, longitude text, depth text, mag text, magtype text,
    nst text, gap text, dmin text, rms text, net text, id text, updated text,
    place text, type text, horizontalerror text, deptherror text, magerror text,
    magnst text, status text, locationsource text, magsource text
);

copy staging_usgs from '/data/large/usgs_20220501_20250501.csv' with (format csv, header true);

insert into analytics.earthquakes (
    event_id, event_ts, event_date, net, magnitude, mag_type, depth_km, latitude, longitude, place, status
)
select
    id,
    time::timestamptz,
    (time::timestamptz at time zone 'UTC')::date,
    net,
    mag::numeric(4,2),
    magtype,
    nullif(depth, '')::numeric(7,3),
    latitude::numeric(8,5),
    longitude::numeric(9,5),
    place,
    status
from staging_usgs
where type = 'earthquake';

drop table staging_usgs;

analyze analytics.earthquakes;

select count(*) as rows, min(event_date) as min_date, max(event_date) as max_date
from analytics.earthquakes;
