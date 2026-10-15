select event_date,
       net,
       sum(events) as events,
       sum(mag_sum) as mag_sum,
       max(mag_max) as mag_max,
       sum(depth_sum) as depth_sum,
       sum(depth_cnt) as depth_cnt
from quakes.mart_daily_net
group by event_date, net
order by event_date, net
