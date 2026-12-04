-- A MergeTree table with an ordering key, monthly partitions and a TTL.
CREATE TABLE IF NOT EXISTS readings
(
    sensor_id   UInt64,
    recorded_at DateTime64(3, 'UTC'),
    value       Decimal(18, 4),
    note        String DEFAULT 'none; really'
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(recorded_at)
ORDER BY (sensor_id, recorded_at)
TTL toDateTime(recorded_at) + INTERVAL 2 YEAR;
