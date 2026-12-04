ALTER TABLE readings ADD COLUMN IF NOT EXISTS unit LowCardinality(String) DEFAULT 'C';

/* A second statement in the same file; each runs as a request of its own. */
CREATE TABLE IF NOT EXISTS daily_totals
(
    sensor_id UInt64,
    day       Date,
    total     Decimal(38, 4)
)
ENGINE = SummingMergeTree
ORDER BY (sensor_id, day);
