optimize table quakes.events_by_net final;

optimize table quakes.events_by_date final;

alter table quakes.mart_daily_net delete where event_date >= '2025-04-01' settings mutations_sync = 2;

insert into quakes.mart_daily_net
select
    event_date,
    net,
    count() as events,
    sum(magnitude) as mag_sum,
    max(magnitude) as mag_max,
    sumIf(assumeNotNull(depth_km), depth_km is not null) as depth_sum,
    count(depth_km) as depth_cnt
from quakes.events_by_net final
where event_type = 'earthquake' and event_date >= '2025-04-01'
group by event_date, net;

optimize table quakes.mart_daily_net final;
