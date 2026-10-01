drop table if exists analytics.earthquakes_part;

create table analytics.earthquakes_part (
    event_id text not null,
    event_ts timestamptz not null,
    event_date date not null,
    net text not null,
    magnitude numeric(4,2) not null,
    mag_type text,
    depth_km numeric(7,3),
    latitude numeric(8,5),
    longitude numeric(9,5),
    place text,
    status text,
    primary key (event_id, event_date)
) partition by range (event_date);

create table analytics.earthquakes_part_2022 partition of analytics.earthquakes_part
    for values from ('2022-05-01') to ('2023-01-01');
create table analytics.earthquakes_part_2023 partition of analytics.earthquakes_part
    for values from ('2023-01-01') to ('2024-01-01');
create table analytics.earthquakes_part_2024 partition of analytics.earthquakes_part
    for values from ('2024-01-01') to ('2025-01-01');
create table analytics.earthquakes_part_2025 partition of analytics.earthquakes_part
    for values from ('2025-01-01') to ('2025-05-01');

create index idx_earthquakes_part_net_date on analytics.earthquakes_part (net, event_date);

insert into analytics.earthquakes_part
select * from analytics.earthquakes;

analyze analytics.earthquakes_part;

select tableoid::regclass as partition, count(*) as rows,
       min(event_date) as min_date, max(event_date) as max_date
from analytics.earthquakes_part
group by tableoid
order by partition;
