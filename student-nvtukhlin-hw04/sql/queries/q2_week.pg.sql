select net,
       count(*) as events,
       sum(magnitude) as mag_sum,
       max(magnitude) as mag_max
from quakes.events
where event_date >= date '2024-06-01' and event_date < date '2024-06-08'
  and event_type = 'earthquake'
group by net
order by net
