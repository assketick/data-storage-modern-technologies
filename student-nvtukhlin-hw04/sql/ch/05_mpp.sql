select
    'cityHash64(event_id) % 4' as distribution_key,
    cityHash64(event_id) % 4 as segment,
    count() as rows,
    round(100 * count() / sum(count()) over (), 2) as pct
from quakes.events_by_net final
where event_type = 'earthquake'
group by segment
order by segment
format PrettyCompactMonoBlock;

select
    'cityHash64(net) % 4' as distribution_key,
    cityHash64(net) % 4 as segment,
    count() as rows,
    round(100 * count() / sum(count()) over (), 2) as pct,
    arraySort(groupUniqArray(net)) as nets
from quakes.events_by_net final
where event_type = 'earthquake'
group by segment
order by segment
format PrettyCompactMonoBlock;

select
    net,
    count() as rows,
    round(100 * count() / sum(count()) over (), 2) as pct
from quakes.events_by_net final
where event_type = 'earthquake'
group by net
order by rows desc
limit 10
format PrettyCompactMonoBlock;

select
    uniqExact(net) as distinct_networks,
    sum(per_day) as fact_rows,
    count() as net_day_groups,
    max(per_day) as max_events_per_net_day,
    round(avg(per_day), 2) as avg_events_per_net_day
from
(
    select net, event_date, count() as per_day
    from quakes.events_by_net final
    where event_type = 'earthquake'
    group by net, event_date
)
format PrettyCompactMonoBlock;
