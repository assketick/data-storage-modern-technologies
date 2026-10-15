create table if not exists quakes.mart_daily_net
(
    event_date Date,
    net LowCardinality(String),
    events SimpleAggregateFunction(sum, UInt64),
    mag_sum SimpleAggregateFunction(sum, Decimal(38, 15)),
    mag_max SimpleAggregateFunction(max, Decimal(18, 15)),
    depth_sum SimpleAggregateFunction(sum, Decimal(38, 15)),
    depth_cnt SimpleAggregateFunction(sum, UInt64)
)
engine = AggregatingMergeTree
order by (event_date, net);

create materialized view if not exists quakes.mv_mart_daily_net to quakes.mart_daily_net
as select
    event_date,
    net,
    count() as events,
    sum(magnitude) as mag_sum,
    max(magnitude) as mag_max,
    sumIf(assumeNotNull(depth_km), depth_km is not null) as depth_sum,
    count(depth_km) as depth_cnt
from quakes.events_landing
where event_type = 'earthquake'
group by event_date, net;
