ALTER TABLE ledger_entries ADD COLUMN IF NOT EXISTS source LowCardinality(String) DEFAULT 'manual';
