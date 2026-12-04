-- One row per posting. Entries are immutable: a correction is a new entry.
CREATE TABLE IF NOT EXISTS ledger_entries
(
    tenant_id  UInt64,
    account_id UInt64,
    entry_id   UUID,
    posted_at  DateTime64(6, 'UTC'),
    amount     Decimal(18, 4),
    currency   LowCardinality(String),
    -- An empty memo means "no memo", so the column doesn't need to be Nullable.
    memo       String,
    -- The entry this one reverses. NULL means the entry is not a reversal.
    reversal_of Nullable(UUID),
    tags       Array(String)
)
ENGINE = MergeTree
-- A month per partition keeps old data cheap to drop and recent data cheap to scan.
PARTITION BY toYYYYMM(posted_at)
-- A tenant's account is one contiguous range, in posting order.
ORDER BY (tenant_id, account_id, posted_at, entry_id)
-- Entries are kept for seven years. With `ttl_only_drop_parts`, an expired month is dropped as
-- whole parts instead of being rewritten row by row.
TTL toDateTime(posted_at) + INTERVAL 7 YEAR
SETTINGS
    ttl_only_drop_parts = 1,
    -- Lets a retried insert be recognized by its deduplication token.
    non_replicated_deduplication_window = 1000;
