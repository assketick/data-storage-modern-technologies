create schema if not exists quakes;

create table if not exists quakes.events (
    event_id text primary key,
    event_time timestamptz not null,
    event_date date not null,
    updated_time timestamptz not null,
    net text not null,
    event_type text not null,
    status text not null,
    mag_type text,
    magnitude numeric(18, 15) not null,
    depth_km numeric(18, 15),
    latitude numeric(18, 15) not null,
    longitude numeric(18, 15) not null,
    place text
);

create table if not exists quakes.events_staging (like quakes.events);

create table if not exists quakes.load_log (
    batch text not null,
    staged_rows bigint not null,
    inserted_or_updated bigint not null,
    loaded_at timestamptz not null default clock_timestamp()
);
