//! The adapter against the official client used directly, with identical queries and inserts.
//!
//! Both sides talk to the same server with LZ4 compression and row validation on. The "raw"
//! side is `clickhouse::Client::default()`, the way an application would use the client without
//! this crate. The "adapter" side goes through `laravel_rust_clickhouse::Connection`, which adds
//! a query ID, timeouts, a server-side execution limit, metrics and a log event per statement,
//! and, for inserts, byte accounting and retained batches.
//!
//! Run it with `cargo bench`, against the server from `docker-compose.yml`. Set
//! `CLICKHOUSE_TEST_URL` to use another server.

use std::hint::black_box;
use std::time::Duration;

use clickhouse::Row;
use criterion::{BenchmarkId, Criterion, Throughput};
use laravel_rust_clickhouse::{
    ClickHouseConfig, ClickHouseManager, Compression, Connection, ConnectionConfig,
};
use serde::{Deserialize, Serialize};
use tokio::runtime::Runtime;

const DATABASE: &str = "lrc_bench";
const STREAM_ROWS: u64 = 200_000;
const INSERT_ROWS: u64 = 50_000;
const BATCH_ROWS: u64 = 10_000;

const SCALAR: &str = "SELECT sum(number) FROM numbers(1000)";
const PARAMETERIZED: &str = "SELECT count() FROM numbers(1000) WHERE number % {modulus:UInt64} = 0";
const STREAM: &str = "SELECT number AS id, toUInt64(number % 100) AS tenant_id, toInt64(number) - 100000 AS amount, \
                      toString(number % 7) AS kind, concat('note-', toString(number)) AS note FROM numbers(200000)";

#[derive(Debug, Clone, Row, Serialize, Deserialize)]
struct Event {
    id: u64,
    tenant_id: u64,
    amount: i64,
    kind: String,
    note: String,
}

fn events() -> Vec<Event> {
    (0..INSERT_ROWS)
        .map(|id| Event {
            id,
            tenant_id: id % 100,
            amount: i64::try_from(id).unwrap_or(0) - 100_000,
            kind: (id % 7).to_string(),
            note: format!("note-{id}"),
        })
        .collect()
}

fn url() -> String {
    std::env::var("CLICKHOUSE_TEST_URL").unwrap_or_else(|_| "http://127.0.0.1:8123".to_owned())
}

fn adapter() -> Connection {
    let mut config = ClickHouseConfig::default();
    config.add_connection(
        "default",
        ConnectionConfig::new(url())
            .database(DATABASE)
            .compression(Compression::Lz4),
    );

    ClickHouseManager::new(&config)
        .default_connection()
        .expect("the benchmark connection is valid")
}

fn raw() -> clickhouse::Client {
    clickhouse::Client::default()
        .with_url(url())
        .with_database(DATABASE)
        .with_compression(clickhouse::Compression::Lz4)
}

async fn prepare() {
    let admin = adapter().with_database("default");
    admin
        .execute(&format!("CREATE DATABASE IF NOT EXISTS {DATABASE}"))
        .await
        .expect("the test server is running: start it with `docker compose up -d --wait`");

    // The Null engine parses and discards rows, so the inserts measure the client and the
    // protocol, and the server's merges don't add noise.
    for table in ["events_adapter", "events_raw"] {
        admin
            .execute(&format!(
                "CREATE TABLE IF NOT EXISTS {DATABASE}.{table} \
                 (id UInt64, tenant_id UInt64, amount Int64, kind String, note String) ENGINE = Null"
            ))
            .await
            .expect("the benchmark tables can be created");
    }
}

async fn clean_up() {
    let _ = adapter()
        .with_database("default")
        .execute(&format!("DROP DATABASE IF EXISTS {DATABASE} SYNC"))
        .await;
}

fn reads(
    criterion: &mut Criterion,
    runtime: &Runtime,
    adapter: &Connection,
    raw: &clickhouse::Client,
) {
    let mut group = criterion.benchmark_group("scalar");
    group.bench_function(BenchmarkId::from_parameter("adapter"), |bencher| {
        bencher
            .to_async(runtime)
            .iter(|| async { black_box(adapter.query(SCALAR).scalar::<u64>().await.unwrap()) });
    });
    group.bench_function(BenchmarkId::from_parameter("raw"), |bencher| {
        bencher
            .to_async(runtime)
            .iter(|| async { black_box(raw.query(SCALAR).fetch_one::<u64>().await.unwrap()) });
    });
    group.finish();

    let mut group = criterion.benchmark_group("parameterized_scalar");
    group.bench_function(BenchmarkId::from_parameter("adapter"), |bencher| {
        bencher.to_async(runtime).iter(|| async {
            black_box(
                adapter
                    .query(PARAMETERIZED)
                    .param("modulus", 7_u64)
                    .scalar::<u64>()
                    .await
                    .unwrap(),
            )
        });
    });
    group.bench_function(BenchmarkId::from_parameter("raw"), |bencher| {
        bencher.to_async(runtime).iter(|| async {
            black_box(
                raw.query_raw(PARAMETERIZED)
                    .param("modulus", 7_u64)
                    .fetch_one::<u64>()
                    .await
                    .unwrap(),
            )
        });
    });
    group.finish();

    let mut group = criterion.benchmark_group("stream_200k_rows");
    group.throughput(Throughput::Elements(STREAM_ROWS));
    group.sample_size(30);
    group.bench_function(BenchmarkId::from_parameter("adapter"), |bencher| {
        bencher.to_async(runtime).iter(|| async {
            let mut stream = adapter.query(STREAM).stream::<Event>().unwrap();
            let mut total = 0_i64;
            while let Some(event) = stream.try_next().await.unwrap() {
                total += event.amount;
            }
            black_box(total)
        });
    });
    group.bench_function(BenchmarkId::from_parameter("raw"), |bencher| {
        bencher.to_async(runtime).iter(|| async {
            let mut cursor = raw.query(STREAM).fetch::<Event>().unwrap();
            let mut total = 0_i64;
            while let Some(event) = cursor.next().await.unwrap() {
                total += event.amount;
            }
            black_box(total)
        });
    });
    group.finish();
}

fn inserts(
    criterion: &mut Criterion,
    runtime: &Runtime,
    adapter: &Connection,
    raw: &clickhouse::Client,
) {
    let rows = events();

    let mut group = criterion.benchmark_group("insert_50k_rows");
    group.throughput(Throughput::Elements(INSERT_ROWS));
    group.sample_size(30);
    group.bench_function(BenchmarkId::from_parameter("adapter"), |bencher| {
        bencher.to_async(runtime).iter(|| async {
            let report = adapter
                .insert::<Event>("events_adapter")
                .send(&rows)
                .await
                .unwrap();
            black_box(report.rows)
        });
    });
    group.bench_function(BenchmarkId::from_parameter("raw"), |bencher| {
        bencher.to_async(runtime).iter(|| async {
            let mut insert = raw.insert::<Event>("events_raw").await.unwrap();
            for row in &rows {
                insert.write(row).await.unwrap();
            }
            insert.end().await.unwrap();
        });
    });
    group.finish();

    // Batches of 10,000 rows: the adapter's bounded buffer against the client's `Inserter`.
    let mut group = criterion.benchmark_group("buffered_insert_50k_rows");
    group.throughput(Throughput::Elements(INSERT_ROWS));
    group.sample_size(30);
    group.bench_function(BenchmarkId::from_parameter("adapter"), |bencher| {
        bencher.to_async(runtime).iter(|| async {
            let buffer = adapter
                .insert_buffer::<Event>("events_adapter")
                .max_rows(BATCH_ROWS)
                .max_bytes(u64::MAX)
                .max_interval(Duration::from_secs(3_600))
                .build()
                .unwrap();
            for row in &rows {
                buffer.write(row.clone()).await.unwrap();
            }
            buffer.close().await.unwrap();
        });
    });
    group.bench_function(BenchmarkId::from_parameter("raw"), |bencher| {
        bencher.to_async(runtime).iter(|| async {
            let mut inserter = raw
                .inserter::<Event>("events_raw")
                .with_max_rows(BATCH_ROWS);
            for row in &rows {
                // The same clone, so both sides pay for owning each row.
                let row = row.clone();
                inserter.write(&row).await.unwrap();
                inserter.commit().await.unwrap();
            }
            inserter.end().await.unwrap();
        });
    });
    group.finish();
}

fn main() {
    let runtime = Runtime::new().expect("a Tokio runtime");
    runtime.block_on(prepare());

    let adapter = adapter();
    let raw = raw();
    // Open both pools, and let both sides read the table's columns, before anything is timed.
    runtime.block_on(async {
        adapter.ping().await.unwrap();
        raw.query("SELECT 1").fetch_one::<u8>().await.unwrap();
    });

    let mut criterion = Criterion::default()
        .measurement_time(Duration::from_secs(8))
        .warm_up_time(Duration::from_secs(2))
        .configure_from_args();
    reads(&mut criterion, &runtime, &adapter, &raw);
    inserts(&mut criterion, &runtime, &adapter, &raw);
    criterion.final_summary();

    runtime.block_on(clean_up());
}
