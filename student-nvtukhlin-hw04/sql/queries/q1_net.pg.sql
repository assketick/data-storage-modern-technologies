select date_trunc('month', event_date)::date as month,
       count(*) as events,
       sum(magnitude) as mag_sum,
       max(magnitude) as mag_max
from quakes.events
where net = 'nc' and event_type = 'earthquake'
group by 1
order by 1
