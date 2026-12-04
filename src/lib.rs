//! ClickHouse for [Laravel Rust](https://crates.io/crates/laravel-rust), on the official
//! [`clickhouse`] client.
//!
//! The crate adds named ClickHouse connections to a Laravel application: typed reads and
//! streams, parameterized SQL, a small fluent `SELECT`, bulk inserts through bounded buffers,
//! and versioned SQL migrations.
//!
//! # Setup
//!
//! Register the provider in `src/app.rs` and set `CLICKHOUSE_URL`:
//!
//! ```
//! use laravel::Application;
//! use laravel_rust_clickhouse::ClickHouseServiceProvider;
//!
//! Application::configure().with_providers(|providers| {
//!     providers.add(ClickHouseServiceProvider::new());
//! });
//! ```
//!
//! Then resolve a connection anywhere in the application:
//!
//! ```no_run
//! use laravel_rust_clickhouse::Row;
//! use serde::Deserialize;
//!
//! #[derive(Row, Deserialize)]
//! struct AccountTotal {
//!     account_id: u64,
//!     entries: u64,
//! }
//!
//! # async fn example() -> laravel::Result<()> {
//! let connection = laravel_rust_clickhouse::default_connection().await?;
//!
//! let totals: Vec<AccountTotal> = connection
//!     .query(
//!         "SELECT account_id, count() AS entries FROM entries \
//!          WHERE tenant_id = {tenant:UInt64} GROUP BY account_id",
//!     )
//!     .param("tenant", 42_u64)
//!     .all()
//!     .await?;
//! # let _ = totals;
//! # Ok(()) }
//! ```
//!
//! # What's where
//!
//! | To | Use |
//! | --- | --- |
//! | Define connections | [`ClickHouseConfig`], [`ConnectionConfig`] |
//! | Get a connection | [`default_connection`], [`connection`], [`ClickHouseManager`] |
//! | Bind a tenant's database or user | [`Connection::with_database`], [`Connection::with_credentials`] |
//! | Run parameterized SQL | [`Connection::query`], [`Query`] |
//! | Build a simple `SELECT` | [`Connection::table`], [`Select`] |
//! | Stream rows | [`Query::stream`], [`RowStream`] |
//! | Insert a batch | [`Connection::insert`], [`Insert`] |
//! | Insert continuously | [`Connection::insert_buffer`], [`InsertBuffer`] |
//! | Migrate | [`migrations!`], [`Migrator`], `clickhouse:migrate` |
//! | Keep decimals and timestamps exact | [`types`] |
//! | Measure | [`Connection::metrics`], [`QueryObserver`] |
//!
//! # Tenants
//!
//! A [`Connection`] is immutable. Changing its database, user or settings returns a new handle
//! on the same HTTP pool, so two requests can't inherit each other's tenant: there's no shared
//! "current database" for one of them to change under the other.
//!
//! # Values, names and logs
//!
//! Values are bound as server-side parameters and never spliced into SQL. Names are quoted as
//! identifiers. Log lines and [`QueryEvent`]s carry the connection, the query ID, timings, rows
//! and bytes, and never a bound value, a row or a credential.

mod builder;
mod commands;
mod config;
mod connection;
mod error;
mod insert;
mod metrics;
mod migrate;
mod provider;
mod query;
mod size;
pub mod sql;
mod transport;
pub mod types;

/// The official ClickHouse client this crate is built on, for its `Row` derive and serde
/// helpers such as `clickhouse::serde::uuid`.
pub use clickhouse;
/// Derives the mapping between a struct and a row. Pair it with `serde::Serialize` to insert
/// and `serde::Deserialize` to read.
pub use clickhouse::Row;
/// Embeds a directory of `.sql` migrations in the binary, as a function that returns
/// [`Migrations`].
///
/// The path is relative to the crate's `Cargo.toml`. Every `.sql` file directly inside the
/// directory becomes a migration named after the file, and the migrations run in the order of
/// their names.
///
/// ```ignore
/// laravel_rust_clickhouse::migrations!(pub fn migrations = "database/clickhouse");
///
/// let provider = ClickHouseServiceProvider::new().with_migrations(migrations());
/// ```
///
/// Add `println!("cargo::rerun-if-changed=database/clickhouse");` to `build.rs`, so a new
/// migration file rebuilds the crate.
pub use laravel_rust_clickhouse_macros::migrations;

pub use builder::{IntoExpr, IntoValue, Op, Raw, Select, SqlTyped, Value, raw};
pub use commands::{Migrate, MigrateStatus};
pub use config::{
    Auth, ClickHouseConfig, Compression, ConnectionConfig, MigrationConfig, Secret, Tls, TlsRoots,
};
pub use connection::{ClickHouseManager, Connection};
pub use error::{
    Error, MigrationError, QueryError, QueryErrorKind, Result, WriteError, WriteOutcome,
};
pub use insert::{
    BufferLimits, BufferStats, FailedBatch, Idempotency, Insert, InsertBuffer, InsertBufferBuilder,
    InsertReport, InsertRow, RetryPolicy,
};
pub use metrics::{MetricsSnapshot, Operation, QueryEvent, QueryObserver, QueryStats};
pub use migrate::{
    AppliedMigration, Migration, MigrationReport, MigrationState, MigrationStatus, Migrations,
    Migrator,
};
pub use provider::{
    ClickHouseServiceProvider, FLUSH_TICK, RegisteredMigrations, connection, default_connection,
};
pub use query::{CancelHandle, Query, RowStream};
