# laravel-rust-clickhouse

[![CI](https://github.com/janyksteenbeek/laravel-rust-clickhouse/actions/workflows/ci.yml/badge.svg)](https://github.com/janyksteenbeek/laravel-rust-clickhouse/actions/workflows/ci.yml)

ClickHouse for [Laravel Rust](https://crates.io/crates/laravel-rust), built on the official
[`clickhouse`](https://crates.io/crates/clickhouse) client.

The crate adds named ClickHouse connections to a Laravel application through a service provider:

- typed reads and streams, with values bound as server-side parameters
- a small fluent `SELECT`
- bulk inserts through bounded buffers, with backpressure and explicit failure outcomes
- versioned SQL migrations, embedded in the binary
- immutable connection handles, so one request can't change another's tenant
- exact decimal and timestamp types, timeouts and cancellation that reach the server, and metrics
  that never contain your data

## Requirements

- Rust 1.99 or later
- `laravel-rust` 0.2
- A ClickHouse server reachable over HTTP or HTTPS. The tests, the benchmark and the example run
  against 26.8.

The official client is pinned to `clickhouse` 0.15.3, because its transport types are part of how
this crate builds its HTTP pool.

## Setup

The crate isn't published to crates.io, so depend on it from GitHub:

```toml
[dependencies]
laravel-rust-clickhouse = { git = "https://github.com/janyksteenbeek/laravel-rust-clickhouse" }
```

Register the provider in `src/app.rs`:

```rust
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_rust_clickhouse::ClickHouseServiceProvider;

pub fn configure() -> ApplicationBuilder {
    Application::configure().with_providers(|providers| {
        providers.add(ClickHouseServiceProvider::new());
    })
}
```

The provider binds one `ClickHouseManager` in the service container, registers the
`clickhouse:migrate` and `clickhouse:migrate:status` commands, and adds a tick named
`clickhouse:flush` that flushes open insert buffers on an interval and once more when the
application shuts down. A configuration that can't be used stops the application at boot, and
nothing connects until the first statement needs a socket.

### Configuration

The provider reads the `default` connection from the environment:

| Variable | Default | Meaning |
| --- | --- | --- |
| `CLICKHOUSE_URL` | `http://127.0.0.1:8123` | The HTTP or HTTPS endpoint |
| `CLICKHOUSE_DATABASE` | `default` | The database the connection is bound to |
| `CLICKHOUSE_USERNAME`, `CLICKHOUSE_PASSWORD` | `default`, empty | Credentials |
| `CLICKHOUSE_ACCESS_TOKEN` | none | A JWT access token, instead of a username and password |
| `CLICKHOUSE_COMPRESSION` | `auto` | `none`, `lz4`, `zstd` or `auto` (LZ4 when the `lz4` feature is on) |
| `CLICKHOUSE_TLS_ROOTS` | `webpki` | `webpki` (bundled Mozilla roots) or `native` (the system store) |
| `CLICKHOUSE_TLS_CA_FILE` | none | A PEM file of extra certificate authorities to trust |
| `CLICKHOUSE_CONNECT_TIMEOUT` | `5` | Seconds to wait for a connection to open |
| `CLICKHOUSE_QUERY_TIMEOUT` | `30` | Seconds a query may take; `0` for no limit |
| `CLICKHOUSE_INSERT_TIMEOUT` | `30` | Seconds an insert may take; `0` for no limit |
| `CLICKHOUSE_CONNECTION` | `default` | The name of the default connection |
| `CLICKHOUSE_MIGRATIONS_TABLE` | `clickhouse_migrations` | The table that records applied migrations |
| `CLICKHOUSE_FLUSH_INTERVAL` | `60` | Seconds between flushes of every open insert buffer |

More connections are defined in `with_config`:

```rust
use std::time::Duration;

use laravel_rust_clickhouse::{ClickHouseConfig, ClickHouseServiceProvider, ConnectionConfig};

Application::configure()
    .with_providers(|providers| {
        providers.add(ClickHouseServiceProvider::new());
    })
    .with_config(|config, _env| {
        config.section_mut::<ClickHouseConfig>().add_connection(
            "reporting",
            ConnectionConfig::new("https://reports.internal:8443")
                .database("ledger")
                .credentials("reporting", "…")
                .query_timeout(Duration::from_secs(120))
                .setting("max_threads", "2"),
        );
    })
```

### Cargo features

| Feature | Default | |
| --- | --- | --- |
| `lz4` | yes | LZ4 compression of requests and responses |
| `zstd` | | Zstandard compression |
| `time` | | `time` types in rows, through `clickhouse::serde::time` |
| `chrono` | | `chrono` types in rows, through `clickhouse::serde::chrono` |
| `native-roots` | | Verify TLS certificates against the operating system's trust store |

## Connections and tenants

```rust
use laravel::container::Inject;
use laravel_rust_clickhouse::ClickHouseManager;

// Anywhere in the application:
let connection = laravel_rust_clickhouse::default_connection().await?;
let reporting = laravel_rust_clickhouse::connection("reporting").await?;

// Or injected into a handler or a command:
async fn handler(manager: Inject<ClickHouseManager>) -> laravel::Result<()> {
    let connection = manager.connection("reporting")?;
    // …
    Ok(())
}
```

Connections that share TLS and pool settings share one HTTP client and one connection pool, so
handles are cheap to make and to clone.

A `Connection` is immutable. Binding a tenant returns a new handle on the same pool:

```rust
let tenant = connection
    .with_database("tenant_42")
    .with_credentials("tenant_42_reader", password)
    .with_setting("max_memory_usage", "2000000000")?;
```

The database, the credentials and the settings travel with each request the handle makes. There
is no session and no shared "current database", so one request can't change the context of
another.

## Reading

A row is a struct that derives `Row`, with `Deserialize` to read it and `Serialize` to insert it:

```rust
use laravel_rust_clickhouse::Row;
use laravel_rust_clickhouse::types::Decimal64;
use serde::Deserialize;

#[derive(Row, Deserialize)]
#[clickhouse(crate = "laravel_rust_clickhouse::clickhouse")]
struct AccountSummary {
    account_id: u64,
    entries: u64,
    last_amount: Decimal64<4>,
}
```

The `#[clickhouse(crate = …)]` attribute points the derive at the client this crate re-exports.
Leave it out if your application depends on `clickhouse` directly.

Values are bound as server-side parameters (`{name:Type}`) and never spliced into the SQL. A name
that varies at run time is bound with the `Identifier` type.

```rust
// A scalar.
let entries: u64 = connection
    .query("SELECT count() FROM {table:Identifier} WHERE tenant_id = {tenant:UInt64}")
    .ident("table", "ledger_entries")   // an identifier
    .param("tenant", 42_u64)            // a value
    .scalar()
    .await?;

// Every row. `argMax(amount, posted_at)` is the amount of the latest entry.
let summaries: Vec<AccountSummary> = connection
    .query(
        "SELECT account_id, count() AS entries, argMax(amount, posted_at) AS last_amount
         FROM ledger_entries WHERE tenant_id = {tenant:UInt64}
         GROUP BY account_id ORDER BY account_id",
    )
    .param("tenant", 42_u64)
    .all()
    .await?;
```

| Method | Returns |
| --- | --- |
| `execute()` | Nothing, for DDL and other commands |
| `scalar::<T>()` | The single value of the first row |
| `one::<T>()` | The first row |
| `optional::<T>()` | The first row, or `None` |
| `all::<T>()` | Every row, collected |
| `stream::<T>()` | A `RowStream<T>` |

`scalar` and `one` fail with `QueryErrorKind::RowNotFound` when there's no row. With validation
on (the default), the client checks the row type against the columns the server sends, and a
mismatch is a `QueryErrorKind::Decode` error instead of garbage.

### Streaming

```rust
// A window function: each entry with the balance after it.
let mut statement = connection
    .query(
        "SELECT posted_at, amount,
                sum(amount) OVER (PARTITION BY account_id ORDER BY posted_at, entry_id
                                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_balance
         FROM ledger_entries
         WHERE tenant_id = {tenant:UInt64} AND account_id = {account:UInt64}
         ORDER BY posted_at, entry_id",
    )
    .param("tenant", 42_u64)
    .param("account", 7_u64)
    .stream::<StatementLine>()?;

while let Some(line) = statement.try_next().await? {
    // One row in memory at a time.
}
let stats = statement.stats(); // rows, received and decoded bytes, elapsed, query ID
```

`RowStream` also implements `futures::Stream`. Unread rows wait in the socket, so a slow consumer
slows the server down.

A stream can fail after it has yielded rows, because ClickHouse starts answering before the query
has finished. Such an error says so: `QueryError::rows_yielded` is the number of rows that came
first and `is_partial()` is true, so a consumer knows what it has already acted on.

### The fluent builder

For filtering, `PREWHERE`, grouping, ordering and limits on one table. Anything beyond that is
parameterized SQL through `query`.

```rust
use laravel_rust_clickhouse::{Op, raw};

let rows: Vec<(u64, u64)> = connection
    .table("ledger_entries")                               // quoted as an identifier
    .select_raw("account_id, count() AS entries")          // verbatim SQL
    .prewhere("tenant_id", Op::Eq, 42_u64)                 // column quoted, value bound
    .where_("amount", Op::Ge, minimum)                     // a Decimal64 binds as Decimal(18, 4)
    .where_in("currency", vec!["EUR".to_owned(), "USD".to_owned()])
    .where_raw("posted_at >= {since:DateTime64(6, 'UTC')}")
    .param("since", since)
    .group_by(["account_id"])
    .order_by_desc(raw("entries"))
    .limit(20)
    .all()
    .await?;
```

A `&str` or `String` in a column position is always an identifier: it's quoted, and a dot
separates database, table and column. `raw("…")` and the `*_raw` methods are the only way to pass
SQL verbatim. Values are always bound, with a ClickHouse type taken from the Rust type; use
`Value::typed("Date", …)` to name the type yourself.

### Timeouts and cancellation

- A query's timeout bounds the whole query on the client, and is also sent to the server as
  `max_execution_time`. When the client gives up, it kills the query on the server.
- A stream's timeout bounds the wait for each row, so a stream may run as long as it's being
  read.
- Every query has an ID, generated or chosen with `query_id`, which is what `system.query_log`
  records and what errors and log lines name.
- `query.cancel_handle()` and `stream.cancel_handle()` return a handle that kills the query on the
  server from any task; the query then fails with `QueryErrorKind::Cancelled`.

```rust
let query = connection.query("SELECT …").timeout(Duration::from_secs(5));
let handle = query.cancel_handle();
tokio::spawn(async move { handle.cancel().await });
let result = query.all::<AccountSummary>().await; // Err(kind = Cancelled)
```

## Inserting

### One batch

```rust
let report = connection.insert::<LedgerEntry>("ledger_entries").send(&entries).await?;
// report.rows, report.bytes, report.attempts, report.elapsed, report.query_id
```

### A bounded buffer

```rust
use laravel_rust_clickhouse::Idempotency;

let buffer = connection
    .insert_buffer::<LedgerEntry>("ledger_entries")
    .max_rows(10_000)                        // default 100,000
    .max_bytes(8 * 1024 * 1024)              // default 32 MiB of RowBinary
    .max_interval(Duration::from_secs(1))    // default 1 s
    .idempotency(Idempotency::DeduplicationToken)
    .build()?;

buffer.write(entry).await?;   // waits when the buffer is full
buffer.close().await?;        // the final flush, and where its outcome is reported
```

A batch leaves when it reaches the row bound, the byte bound or the time bound, whichever comes
first. One batch is sent at a time: while it's on its way the next one fills, and when that is
full too, `write` waits. At most two batches are in memory, which is the backpressure.

A buffer is a cheap handle: clone it into every task that writes to the table. Always `close` or
`flush` it before its last handle goes away. The `clickhouse:flush` tick also flushes every open
buffer on an interval and at shutdown.

ClickHouse writes a part for every insert, so keep batches large (10,000 to 100,000 rows) and
about a second apart. For many small, independent writers, turn on server-side async inserts with
`.setting("async_insert", "1").setting("wait_for_async_insert", "1")`, and check how your server
version deduplicates async inserts before you combine them with a deduplication token.

### What a failed insert means

| `WriteOutcome` | What happened | Retried |
| --- | --- | --- |
| `NotSent` | The connection couldn't be opened, or preparing the insert failed. Nothing was sent. | Always, up to `RetryPolicy::max_attempts` |
| `Rejected` | The server refused the rows with an error of its own (unknown table, type mismatch, violated constraint), or the encoder refused a row. | Never |
| `Unknown` | The rows were sent and their fate wasn't reported: the connection broke, the answer timed out, or the server stopped the insert part-way. They may be stored. | Only with an `Idempotency` strategy |

A blind retry of an unknown outcome can store every row twice, so `Idempotency` has to be chosen:

- `None` (the default): no retry. The error is returned with `is_unknown_outcome()` true.
- `DeduplicationToken`: every attempt of a batch carries the same `insert_deduplication_token`,
  so the server drops an attempt whose rows an earlier one committed. The table has to
  deduplicate inserts: a `Replicated*MergeTree` table does by default, and a plain `MergeTree`
  table needs `SETTINGS non_replicated_deduplication_window = N`. On a table that doesn't, the
  token does nothing.
- `AssertedByCaller`: you state that the table absorbs a repeat, for example a
  `ReplacingMergeTree` read with `FINAL` or `argMax`.

A failed flush is never lost silently. The failure stays in the buffer and is returned by the
next `write`, `flush` or `close`, and `take_failed()` hands back the error together with the rows
of the batch, in order:

```rust
if let Err(error) = buffer.close().await {
    if let Some(failed) = buffer.take_failed() {
        // failed.error.outcome, failed.error.code, failed.rows
    }
}
```

ClickHouse commits an insert one block and one partition at a time. A rejected batch that fits
one block (about a million rows by default) and one partition is rejected whole; one that spans
several may leave behind the ones the server finished first.

## Types

| ClickHouse | Rust | Notes |
| --- | --- | --- |
| `Decimal(18, S)` | `types::Decimal64<S>` | An `i64` of scaled units. No floating point anywhere, so the scale is kept. |
| `Decimal(38, S)` | `types::Decimal128<S>` | An `i128` of scaled units. What `sum` returns for a `Decimal64` column. |
| `DateTime64(P)` | `types::DateTime64<P>` | An `i64` of ticks at precision `P`, 0 to 9. |
| `UInt64` | `u64` | The full range, including `u64::MAX`. |
| `UUID` | `uuid::Uuid` | With `#[serde(with = "laravel_rust_clickhouse::clickhouse::serde::uuid")]`. |
| `Nullable(T)` | `Option<T>` | |
| `Array(T)` | `Vec<T>` | Including arrays of decimals, timestamps and nullable values. |

The decimal and timestamp types work as row fields and as parameters, where they bind with their
exact ClickHouse type. `"12.3400".parse::<Decimal64<4>>()` and `to_string()` are exact, and a
value with more digits than the type holds is refused instead of rounded.

## Migrations

A migration is a `.sql` file. Its name is its version, and files run in name order. A file may
hold several statements separated by semicolons.

```sql
-- database/clickhouse/2026_12_01_000000_create_ledger_entries.sql
CREATE TABLE IF NOT EXISTS ledger_entries
(
    tenant_id   UInt64,
    account_id  UInt64,
    entry_id    UUID,
    posted_at   DateTime64(6, 'UTC'),
    amount      Decimal(18, 4),
    currency    LowCardinality(String),
    memo        String,
    reversal_of Nullable(UUID),
    tags        Array(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(posted_at)
ORDER BY (tenant_id, account_id, posted_at, entry_id)
TTL toDateTime(posted_at) + INTERVAL 7 YEAR
SETTINGS ttl_only_drop_parts = 1, non_replicated_deduplication_window = 1000;
```

Embed the directory and hand it to the provider. The path is relative to the crate's
`Cargo.toml`.

```rust
laravel_rust_clickhouse::migrations!(pub fn migrations = "database/clickhouse");

providers.add(ClickHouseServiceProvider::new().with_migrations(migrations()));
```

Add this to `build.rs`, so a new migration file rebuilds the crate:

```rust
fn main() {
    println!("cargo::rerun-if-changed=database/clickhouse");
}
```

Then run them:

```sh
cargo run -- clickhouse:migrate --create-database
cargo run -- clickhouse:migrate:status
```

Or from code: `connection.migrator(migrations()).create_database(true).run().await?`.

- Applied migrations are recorded with a batch number and a SHA-256 checksum. Running again
  applies only what's new.
- Migrations only go forward. One whose file changed after it was applied stops the run with
  `MigrationError::Modified`.
- ClickHouse has no transactional DDL, so a migration that fails part-way isn't recorded, and the
  error names the statement that failed. Write statements that can run again (`IF NOT EXISTS`,
  `IF EXISTS`).
- There is no lock. Run migrations from one place at a time, such as a deploy step.
- In production, `clickhouse:migrate` asks for confirmation unless you pass `--force`.

## TLS, compression and credentials

- TLS certificates are always verified, against the bundled Mozilla roots or the system store,
  plus any CA file you add. There is no option that turns verification off.
- Compression is LZ4 by default, in both directions. `zstd` is behind a feature.
- Passwords and tokens are `Secret` values. They print as `[redacted]` in `Debug` output, and
  credentials in a URL are moved out of it when the configuration is read. Error messages name
  connections, tables and query IDs, never a credential or a bound value.

## Metrics and logs

```rust
let metrics = connection.metrics();
// reads, read_rows, read_bytes, read_decoded_bytes, read_time,
// writes, written_rows, written_bytes, write_time, write_retries,
// commands, command_time, errors

manager.observe(MyObserver); // receives a QueryEvent for every statement
```

A `QueryEvent` carries the connection, the database, the operation, the statement kind, the
table, the query ID, rows, bytes, the elapsed time, the attempt count and an error label. Each
statement is also logged through `tracing` on the `laravel_rust_clickhouse` target, at `debug`
(failures at `warn`). The `debug` line includes the query text, with its literals replaced by
`?`. Parameter values, rows and credentials are never part of an event or a log line.

## Limits

- The transport is ClickHouse's HTTP interface, which is what the official Rust client speaks.
  There are no sessions, so no temporary tables and no `SET` that outlives a statement.
- Rows are sent as RowBinary. A row type has to be a struct that derives `Row`; a tuple of
  custom types can't be inserted.
- The fluent builder covers one table. Joins, CTEs, window functions and subqueries are written
  as parameterized SQL.
- There is no migration rollback, because most ClickHouse DDL can't be undone without losing
  data.
- An insert isn't a transaction: see [What a failed insert means](#what-a-failed-insert-means).

## Example

[`examples/ledger`](examples/ledger) is a minimal Laravel application. It registers the
connection, migrates, inserts 20,000 entries through a bounded buffer, runs the `argMax` summary
on a second named connection, and streams the window-function statement as typed rows.

```sh
scripts/gen-test-certs.sh
docker compose up -d --wait

cd examples/ledger
cp .env.example .env
cargo run -- clickhouse:migrate --create-database
cargo run -- ledger:demo
```

## Development

The tests, the benchmark and the example run against a real ClickHouse, pinned by version and
image digest in `docker-compose.yml`. It listens on `127.0.0.1:8123` (HTTP) and `localhost:8443`
(HTTPS).

```sh
# Once: a throwaway CA and a server certificate for the TLS tests.
scripts/gen-test-certs.sh

# Start the pinned server and wait until it's healthy.
docker compose up -d --wait

cargo test --workspace
cargo test --workspace --all-features
cargo test -p laravel-rust-clickhouse --no-default-features

cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo doc --workspace --no-deps --all-features

# Stop the server and delete its data.
docker compose down -v
```

Set `CLICKHOUSE_TEST_URL` and `CLICKHOUSE_TEST_TLS_URL` to test against a server somewhere else,
or `CLICKHOUSE_HTTP_PORT` and `CLICKHOUSE_HTTPS_PORT` to move the container's ports.

[CI](.github/workflows/ci.yml) runs the same commands on every push to `main` and every pull
request, checks that the crate builds on Rust 1.99, and runs the example.

### Benchmark

`cargo bench --bench adapter_vs_raw` runs identical queries and inserts through the adapter and
through `clickhouse::Client` used directly, against the same server, both with LZ4 and row
validation on. Inserts go to a `Null` table, so they measure the client and the protocol.

| Case | Adapter | Raw client | Adapter vs raw |
| --- | --- | --- | --- |
| Scalar `SELECT` | 965 µs | 857 µs | +13% |
| Scalar `SELECT` with a bound parameter | 1.03 ms | 1.11 ms | −8% |
| Stream 200,000 typed rows | 44.6 ms (4.49 M rows/s) | 42.2 ms (4.74 M rows/s) | +5.5% |
| Insert 50,000 rows in one batch | 69.6 ms (719 K rows/s) | 71.2 ms (702 K rows/s) | −2% |
| Insert 50,000 rows in batches of 10,000 (`InsertBuffer` vs `Inserter`) | 321.4 ms (156 K rows/s) | 321.6 ms (155 K rows/s) | 0% |

Median times from one run on a development laptop, with ClickHouse 26.8.55.16 in a local
container. The differences are the size of the run-to-run noise of such a setup: the largest gap
is about 0.1 ms per statement, and the adapter is ahead on two cases. What the adapter adds per
statement is a query ID, the timeout, counters and a log event, and exact byte counting for
inserts. Run the benchmark yourself for numbers that mean something for your setup.

## License

MIT. See [LICENSE](LICENSE).
