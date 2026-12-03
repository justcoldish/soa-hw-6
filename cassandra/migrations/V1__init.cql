CREATE KEYSPACE IF NOT EXISTS warehouse WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text,
    zone_id text,
    available int,
    reserved int,
    last_event_at timestamp,
    PRIMARY KEY ((product_id, zone_id))
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text,
    zone_id text,
    available int,
    reserved int,
    total_available int STATIC,
    total_reserved int STATIC,
    PRIMARY KEY (product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text,
    product_id text,
    available int,
    reserved int,
    PRIMARY KEY (zone_id, product_id)
);

CREATE TABLE IF NOT EXISTS warehouse.orders (
    order_id text,
    line int,
    status text STATIC,
    created_at timestamp STATIC,
    product_id text,
    zone_id text,
    quantity int,
    PRIMARY KEY (order_id, line)
);

CREATE TABLE IF NOT EXISTS warehouse.events_by_product (
    product_id text,
    event_at timestamp,
    event_id text,
    event_type text,
    zone_id text,
    to_zone_id text,
    quantity int,
    order_id text,
    PRIMARY KEY (product_id, event_at, event_id)
) WITH CLUSTERING ORDER BY (event_at DESC, event_id ASC);

CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id text PRIMARY KEY,
    event_type text,
    processed_at timestamp
) WITH default_time_to_live = 2592000;
