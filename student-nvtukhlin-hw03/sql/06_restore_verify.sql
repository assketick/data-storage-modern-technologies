select net, count(*) as events, round(avg(magnitude), 2) as avg_mag, max(magnitude) as max_mag
from analytics.earthquakes
where net = 'nc' and event_date >= '2023-06-01' and event_date < '2023-06-08'
group by net;

select net, count(*) as events, round(avg(magnitude), 2) as avg_mag, max(magnitude) as max_mag
from analytics.earthquakes
where event_date >= '2022-05-01' and event_date < '2025-05-01'
group by net
order by events desc;

select net, count(*) as events, round(avg(magnitude), 2) as avg_mag, max(magnitude) as max_mag
from analytics.earthquakes_control
group by net
order by events desc;
