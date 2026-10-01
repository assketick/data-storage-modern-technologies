create schema if not exists analytics;

drop table if exists analytics.earthquakes;

create table analytics.earthquakes (
    event_id text primary key,
    event_ts timestamptz not null,
    event_date date not null,
    net text not null,
    magnitude numeric(4,2) not null,
    mag_type text,
    depth_km numeric(7,3),
    latitude numeric(8,5),
    longitude numeric(9,5),
    place text,
    status text
);
