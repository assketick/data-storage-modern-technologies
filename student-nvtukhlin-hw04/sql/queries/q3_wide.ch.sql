select toYear(event_date) as year,
       net,
       count() as events,
       sum(magnitude) as mag_sum,
       max(magnitude) as mag_max,
       sum(depth_km) as depth_sum,
       count(depth_km) as depth_cnt
from quakes.{table}
where event_type = 'earthquake'
group by year, net
order by year, net
