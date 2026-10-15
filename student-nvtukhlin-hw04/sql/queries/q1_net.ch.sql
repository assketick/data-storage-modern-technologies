select toStartOfMonth(event_date) as month,
       count() as events,
       sum(magnitude) as mag_sum,
       max(magnitude) as mag_max
from quakes.{table}
where net = 'nc' and event_type = 'earthquake'
group by month
order by month
