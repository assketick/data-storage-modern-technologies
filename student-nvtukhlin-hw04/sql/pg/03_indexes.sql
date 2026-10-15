create index if not exists events_net_date_idx on quakes.events (net, event_date);

create index if not exists events_date_idx on quakes.events (event_date);

vacuum analyze quakes.events;
