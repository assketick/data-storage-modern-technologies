create database if not exists quakes;

create table if not exists quakes.events_landing
(
    event_id String,
    event_time DateTime64(3, 'UTC'),
    event_date Date,
    updated_time DateTime64(3, 'UTC'),
    net LowCardinality(String),
    event_type LowCardinality(String),
    status LowCardinality(String),
    mag_type LowCardinality(Nullable(String)),
    magnitude Decimal(18, 15),
    depth_km Nullable(Decimal(18, 15)),
    latitude Decimal(18, 15),
    longitude Decimal(18, 15),
    place Nullable(String)
)
engine = Null;

create table if not exists quakes.events_by_net as quakes.events_landing
engine = ReplacingMergeTree(updated_time)
order by (net, event_date, event_id);

create table if not exists quakes.events_by_date as quakes.events_landing
engine = ReplacingMergeTree(updated_time)
order by (event_date, net, event_id);

create materialized view if not exists quakes.mv_events_by_net to quakes.events_by_net
as select * from quakes.events_landing;

create materialized view if not exists quakes.mv_events_by_date to quakes.events_by_date
as select * from quakes.events_landing;
