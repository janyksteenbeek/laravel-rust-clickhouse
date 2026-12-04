use std::time::Duration;

use laravel::console::{Console, command};
use laravel::container::Inject;
use laravel_rust_clickhouse::{ClickHouseManager, Idempotency};

use crate::ledger::{self, Amount, LedgerEntry, PostedAt};

/// Migrate, post sample entries, and read them back.
#[command("ledger:demo")]
pub async fn demo(
    /// The tenant whose ledger to write and read.
    #[arg(long, default_value_t = 42)]
    tenant: u64,
    /// How many entries to post.
    #[arg(long, default_value_t = 20_000)]
    entries: u64,
    /// How many statement lines to print.
    #[arg(long, default_value_t = 5)]
    lines: u64,
    console: &mut Console,
    manager: Inject<ClickHouseManager>,
) -> laravel::Result<()> {
    // The `default` connection, registered by the provider from the `CLICKHOUSE_*` variables.
    let connection = laravel_rust_clickhouse::default_connection().await?;
    console.info(format!(
        "Connected to ClickHouse {} (database `{}`).",
        connection.with_database("default").server_version().await?,
        connection.database()
    ));

    // 1. Migrate. Running it again applies nothing.
    let report = connection
        .migrator(crate::app::migrations())
        .create_database(true)
        .run()
        .await?;
    console.step(format!(
        "Migrations: {} applied, {} already applied.",
        report.applied.len(),
        report.already_applied
    ));

    // 2. Insert through a bounded buffer: a batch leaves at 10,000 rows, 8 MiB or one second,
    //    whichever comes first, and a full buffer makes `write` wait for the server. ClickHouse
    //    writes a part per insert, so batches should be large and about a second apart.
    let buffer = connection
        .insert_buffer::<LedgerEntry>("ledger_entries")
        .max_rows(10_000)
        .max_bytes(8 * 1024 * 1024)
        .max_interval(Duration::from_secs(1))
        // The table deduplicates inserts by token, so a batch whose answer was lost is retried.
        .idempotency(Idempotency::DeduplicationToken)
        .build()?;

    let first_posted_at = PostedAt::from_unix_seconds(1_764_547_200).unwrap_or_default();
    for entry in ledger::sample_entries(tenant, 8, entries, first_posted_at) {
        buffer.write(entry).await?;
    }
    // The final flush is where the last batch's outcome is reported.
    buffer.close().await?;
    let written = buffer.stats();
    console.step(format!(
        "Inserted {} entries in {} batches ({} bytes of RowBinary).",
        written.written_rows, written.flushes, written.written_bytes
    ));

    // 3. An aggregate with argMax, on the `reporting` connection: its own limits, same data.
    let reporting = manager.connection("reporting")?;
    let summaries = ledger::account_summaries(&reporting, tenant).await?;
    console.table(
        [
            "Account",
            "Entries",
            "Balance",
            "Last amount",
            "Last posted (Unix)",
        ],
        summaries.iter().map(|summary| {
            [
                summary.account_id.to_string(),
                summary.entries.to_string(),
                summary.balance.to_string(),
                summary.last_amount.to_string(),
                summary.last_posted_at.to_string(),
            ]
        }),
    );

    // 4. A window function, streamed as typed rows.
    let account = summaries.first().map_or(1, |summary| summary.account_id);
    let mut statement = ledger::statement(&connection, tenant, account)?;
    let mut rows = Vec::new();
    let mut streamed = 0_u64;
    while let Some(line) = statement.try_next().await? {
        if streamed < lines {
            rows.push([
                line.posted_at.to_string(),
                line.entry_id.to_string(),
                line.amount.to_string(),
                line.running_balance.to_string(),
                line.memo,
                line.reversal_of
                    .map(|entry| entry.to_string())
                    .unwrap_or_default(),
            ]);
        }
        streamed += 1;
    }
    let stats = statement.stats();
    console.table(
        [
            "Posted (Unix)",
            "Entry",
            "Amount",
            "Running balance",
            "Memo",
            "Reverses",
        ],
        rows,
    );
    console.step(format!(
        "Streamed {} statement lines for account {account} in {:.1?} ({} bytes received, query {}).",
        stats.rows, stats.elapsed, stats.received_bytes, stats.query_id
    ));

    // 5. The fluent builder, with PREWHERE and a typed decimal parameter.
    let minimum: Amount = "9000".parse()?;
    let large = ledger::count_large_entries(&connection, tenant, minimum).await?;
    console.step(format!("{large} entries of {minimum} or more."));

    let metrics = connection.metrics();
    console.success(format!(
        "Done: {} reads ({} rows, {:.1?}), {} inserts ({} rows, {:.1?}).",
        metrics.reads,
        metrics.read_rows,
        metrics.read_time,
        metrics.writes,
        metrics.written_rows,
        metrics.write_time
    ));

    Ok(())
}
