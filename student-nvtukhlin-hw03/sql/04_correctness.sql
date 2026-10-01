select 'rowcount' as check, (select count(*) from analytics.earthquakes) as base,
       (select count(*) from analytics.earthquakes_part) as part;

select 'base_minus_part' as check, count(*) from (
    select event_id, event_ts, event_date, net, magnitude, mag_type, depth_km, latitude, longitude, place, status
    from analytics.earthquakes
    except all
    select event_id, event_ts, event_date, net, magnitude, mag_type, depth_km, latitude, longitude, place, status
    from analytics.earthquakes_part
) d;

select 'part_minus_base' as check, count(*) from (
    select event_id, event_ts, event_date, net, magnitude, mag_type, depth_km, latitude, longitude, place, status
    from analytics.earthquakes_part
    except all
    select event_id, event_ts, event_date, net, magnitude, mag_type, depth_km, latitude, longitude, place, status
    from analytics.earthquakes
) d;

select 'narrow_base_minus_part' as check, count(*) from (
    select net, count(*) as events, round(avg(magnitude), 2) as avg_mag, max(magnitude) as max_mag
    from analytics.earthquakes
    where net = 'nc' and event_date >= '2023-06-01' and event_date < '2023-06-08'
    group by net
    except all
    select net, count(*) as events, round(avg(magnitude), 2) as avg_mag, max(magnitude) as max_mag
    from analytics.earthquakes_part
    where net = 'nc' and event_date >= '2023-06-01' and event_date < '2023-06-08'
    group by net
) d;

select 'wide_base_minus_part' as check, count(*) from (
    select net, count(*) as events, round(avg(magnitude), 2) as avg_mag, max(magnitude) as max_mag
    from analytics.earthquakes
    where event_date >= '2022-05-01' and event_date < '2025-05-01'
    group by net
    except all
    select net, count(*) as events, round(avg(magnitude), 2) as avg_mag, max(magnitude) as max_mag
    from analytics.earthquakes_part
    where event_date >= '2022-05-01' and event_date < '2025-05-01'
    group by net
) d;
