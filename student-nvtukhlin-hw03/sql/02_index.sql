create index idx_earthquakes_net_date on analytics.earthquakes (net, event_date);

analyze analytics.earthquakes;
