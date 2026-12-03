CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id    text,
    zone_id       text,
    available     int,
    reserved      int,
    updated_at    timestamp,
    last_event_id uuid,
    PRIMARY KEY ((product_id), zone_id)
);

CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id      text PRIMARY KEY,
    total_available int,
    total_reserved  int,
    updated_at      timestamp,
    last_event_id   uuid
);

CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id    text,
    product_id text,
    available  int,
    reserved   int,
    updated_at timestamp,
    PRIMARY KEY ((zone_id), product_id)
);

CREATE TABLE IF NOT EXISTS orders (
    order_id      text PRIMARY KEY,
    status        text,
    items         text,
    created_at    timestamp,
    updated_at    timestamp,
    last_event_id uuid
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id        uuid PRIMARY KEY,
    event_type      text,
    occurred_at     timestamp,
    processed_at    timestamp,
    kafka_partition int,
    kafka_offset    bigint
);

CREATE TABLE IF NOT EXISTS cell_watermarks (
    product_id    text,
    zone_id       text,
    last_event_ts bigint,
    last_event_id uuid,
    PRIMARY KEY ((product_id), zone_id)
);

CREATE TABLE IF NOT EXISTS event_history (
    entity_id   text,
    occurred_at timestamp,
    event_id    uuid,
    event_type  text,
    payload     text,
    PRIMARY KEY ((entity_id), occurred_at, event_id)
) WITH CLUSTERING ORDER BY (occurred_at DESC, event_id ASC);

CREATE TABLE IF NOT EXISTS zones (
    zone_id  text PRIMARY KEY,
    name     text,
    capacity int
);
