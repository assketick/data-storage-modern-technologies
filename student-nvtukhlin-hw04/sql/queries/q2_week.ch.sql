select net,
       count() as events,
       sum(magnitude) as mag_sum,
       max(magnitude) as mag_max
from quakes.{table}
where event_date >= toDate('2024-06-01') and event_date < toDate('2024-06-08')
  and event_type = 'earthquake'
group by net
order by net
