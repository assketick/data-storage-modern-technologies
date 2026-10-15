select event_date,
       net,
       count(*) as events,
       sum(magnitude) as mag_sum,
       max(magnitude) as mag_max,
       coalesce(sum(depth_km), 0) as depth_sum,
       count(depth_km) as depth_cnt,
       avg(magnitude) as mag_avg
from quakes.events
where event_type = 'earthquake'
group by event_date, net
order by event_date, net
