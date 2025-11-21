CREATE TABLE IF NOT EXISTS events
(
    ts             DateTime,
    event_date     Date DEFAULT toDate(ts),

    event_type     LowCardinality(String),

    user_id        UInt32,
    session_id     String,

    outfit_id      UInt32,
    marketplace_id UInt32,
    price          Float64,
    gender         LowCardinality(String),
    colors         Array(LowCardinality(String)),
    material       LowCardinality(String),

    traffic_source LowCardinality(String),
    device         LowCardinality(String),

    feed_id        UInt32,
    brand_id       UInt32
)
ENGINE = MergeTree()
PARTITION BY event_date
ORDER BY (event_date, ts, user_id);

-- задел под Vector: сырые события целиком
CREATE TABLE IF NOT EXISTS events_raw
(
    ts   DateTime,
    raw  String
)
ENGINE = MergeTree()
PARTITION BY toDate(ts)
ORDER BY ts;
