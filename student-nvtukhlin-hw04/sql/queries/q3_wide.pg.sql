select extract(year from event_date)::int as year,
       net,
       count(*) as events,
       sum(magnitude) as mag_sum,
       max(magnitude) as mag_max,
       sum(depth_km) as depth_sum,
       count(depth_km) as depth_cnt
from quakes.events
where event_type = 'earthquake'
group by 1, 2
order by 1, 2
