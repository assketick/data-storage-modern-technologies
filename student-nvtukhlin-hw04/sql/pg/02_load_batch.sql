set time zone 'UTC';

begin;

truncate quakes.events_staging;

copy quakes.events_staging from :'file' with (format text);

with upserted as (
    insert into quakes.events
    select * from quakes.events_staging
    on conflict (event_id) do update set
        event_time = excluded.event_time,
        event_date = excluded.event_date,
        updated_time = excluded.updated_time,
        net = excluded.net,
        event_type = excluded.event_type,
        status = excluded.status,
        mag_type = excluded.mag_type,
        magnitude = excluded.magnitude,
        depth_km = excluded.depth_km,
        latitude = excluded.latitude,
        longitude = excluded.longitude,
        place = excluded.place
    where excluded.updated_time > quakes.events.updated_time
    returning 1
)
insert into quakes.load_log (batch, staged_rows, inserted_or_updated)
select :'batch', (select count(*) from quakes.events_staging), count(*)
from upserted;

commit;

\pset footer off
select batch, staged_rows, inserted_or_updated,
       (select count(*) from quakes.events) as events_total
from quakes.load_log
order by loaded_at desc
limit 1;
