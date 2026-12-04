//! Versioned SQL migrations.
//!
//! A migration is a `.sql` file named so that the files sort in the order they were written,
//! such as `2026_12_01_000000_create_ledger_entries.sql`. [`migrations!`](crate::migrations)
//! embeds a directory of them in the binary.
//!
//! ClickHouse has no transactional DDL and runs one statement per request, so the migrator
//! works like this:
//!
//! - A file's statements run one at a time, in order.
//! - A migration is recorded only after its last statement succeeds. When a statement fails, the
//!   ones before it stay applied and the next run starts the file from its first statement.
//!   Write statements that can run twice: `CREATE TABLE IF NOT EXISTS`, `ADD COLUMN IF NOT
//!   EXISTS`, `DROP ... IF EXISTS`.
//! - Migrations are forward-only. Each applied migration's SHA-256 checksum is recorded, and a
//!   run refuses to continue when an applied file has been edited.
//! - There is no lock. Run migrations from one place at a time, such as a deploy step.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt::{self, Write as _};
use std::time::{Duration, Instant};

use clickhouse::Row;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::connection::Connection;
use crate::error::{Error, MigrationError, Result};
use crate::insert::{Idempotency, RetryPolicy};
use crate::sql;

/// One migration: a name that orders it, and its SQL.
#[derive(Clone, PartialEq, Eq)]
pub struct Migration {
    name: String,
    sql: Cow<'static, str>,
}

impl Migration {
    /// A migration from a name and its SQL, which may hold several statements separated by
    /// semicolons.
    pub fn new(name: impl Into<String>, sql: impl Into<Cow<'static, str>>) -> Self {
        Self {
            name: name.into(),
            sql: sql.into(),
        }
    }

    /// The name, which is the file's name without `.sql`.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The SQL as written.
    #[must_use]
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// The statements the migration runs, in order.
    #[must_use]
    pub fn statements(&self) -> Vec<String> {
        sql::split_statements(&self.sql)
    }

    /// The SHA-256 of the SQL, as hex. Line endings and surrounding whitespace don't count, so a
    /// checkout on Windows has the same checksum.
    #[must_use]
    pub fn checksum(&self) -> String {
        let normalized = self.sql.replace("\r\n", "\n");
        let digest = Sha256::digest(normalized.trim().as_bytes());

        digest
            .iter()
            .fold(String::with_capacity(64), |mut hex, byte| {
                let _ = write!(hex, "{byte:02x}");
                hex
            })
    }
}

impl fmt::Debug for Migration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Migration")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// An ordered set of migrations.
///
/// ```
/// use laravel_rust_clickhouse::Migrations;
///
/// let migrations = Migrations::new()
///     .add("2026_12_01_000000_create_entries", "CREATE TABLE IF NOT EXISTS entries (id UInt64) ENGINE = MergeTree ORDER BY id")
///     .add("2026_12_02_000000_add_note", "ALTER TABLE entries ADD COLUMN IF NOT EXISTS note String");
///
/// assert_eq!(migrations.len(), 2);
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Migrations {
    list: Vec<Migration>,
}

impl Migrations {
    /// An empty set.
    #[must_use]
    pub const fn new() -> Self {
        Self { list: Vec::new() }
    }

    /// The set [`migrations!`](crate::migrations) builds from the files it embedded.
    #[doc(hidden)]
    #[must_use]
    pub fn from_embedded(files: &[(&'static str, &'static str)]) -> Self {
        files.iter().fold(Self::new(), |migrations, (name, sql)| {
            migrations.add(*name, *sql)
        })
    }

    /// Adds a migration. The set stays ordered by name.
    #[must_use]
    pub fn add(mut self, name: impl Into<String>, sql: impl Into<Cow<'static, str>>) -> Self {
        self.list.push(Migration::new(name, sql));
        self.list.sort_by(|a, b| a.name.cmp(&b.name));
        self
    }

    /// Adds every migration of another set.
    #[must_use]
    pub fn merge(mut self, other: Self) -> Self {
        self.list.extend(other.list);
        self.list.sort_by(|a, b| a.name.cmp(&b.name));
        self
    }

    /// The migrations, ordered by name.
    pub fn iter(&self) -> impl Iterator<Item = &Migration> {
        self.list.iter()
    }

    /// How many migrations the set holds.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.list.len()
    }

    /// Whether the set holds no migrations.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// Checks that every migration has a name of its own and at least one statement.
    fn validate(&self) -> Result<(), MigrationError> {
        for pair in self.list.windows(2) {
            if pair[0].name == pair[1].name {
                return Err(MigrationError::Duplicate(pair[0].name.clone()));
            }
        }
        for migration in &self.list {
            if migration.name.is_empty() || migration.statements().is_empty() {
                return Err(MigrationError::Empty(migration.name.clone()));
            }
        }

        Ok(())
    }
}

/// A row of the table that records applied migrations.
#[derive(Debug, Row, Serialize)]
#[clickhouse(crate = "clickhouse")]
struct NewRecord {
    migration: String,
    batch: u32,
    checksum: String,
    statements: u32,
    execution_ms: u64,
}

#[derive(Debug, Row, Deserialize)]
#[clickhouse(crate = "clickhouse")]
struct Record {
    migration: String,
    #[serde(rename = "first_batch")]
    batch: u32,
    #[serde(rename = "first_checksum")]
    checksum: String,
}

/// Where a migration stands.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MigrationState {
    /// It has run, in this batch.
    Applied {
        /// The number of the run that applied it. Migrations applied together share a batch.
        batch: u32,
    },
    /// It hasn't run yet.
    Pending,
    /// It has run, and its file was edited afterwards.
    Modified {
        /// The number of the run that applied it.
        batch: u32,
    },
    /// It's recorded as applied, and its file is no longer in the set.
    Missing {
        /// The number of the run that applied it.
        batch: u32,
    },
}

/// A migration and where it stands, from [`Migrator::status`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationStatus {
    /// The migration's name.
    pub name: String,
    /// Where it stands.
    pub state: MigrationState,
}

/// A migration that a run applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedMigration {
    /// The migration's name.
    pub name: String,
    /// How many statements it ran.
    pub statements: usize,
    /// How long they took.
    pub elapsed: Duration,
}

/// What a run did, from [`Migrator::run`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MigrationReport {
    /// The migrations this run applied, in order. Empty when there was nothing to do.
    pub applied: Vec<AppliedMigration>,
    /// The batch number they were recorded under, when any were applied.
    pub batch: Option<u32>,
    /// How many migrations had already run.
    pub already_applied: usize,
}

/// Applies [`Migrations`] through one [`Connection`], to the database it's bound to.
///
/// ```no_run
/// # async fn example(connection: &laravel_rust_clickhouse::Connection) -> laravel_rust_clickhouse::Result<()> {
/// use laravel_rust_clickhouse::Migrations;
///
/// let migrations = Migrations::new().add(
///     "2026_12_01_000000_create_entries",
///     "CREATE TABLE IF NOT EXISTS entries (id UInt64) ENGINE = MergeTree ORDER BY id",
/// );
///
/// let report = connection.migrator(migrations).run().await?;
/// println!("applied {} migrations", report.applied.len());
/// # Ok(()) }
/// ```
#[derive(Debug, Clone)]
#[must_use = "a migrator does nothing until it's run"]
pub struct Migrator {
    connection: Connection,
    migrations: Migrations,
    table: String,
    engine: String,
    create_database: bool,
    statement_timeout: Option<Duration>,
}

impl Migrator {
    pub(crate) fn new(connection: Connection, migrations: Migrations) -> Self {
        let config = connection.inner.migrations.clone();

        Self {
            connection,
            migrations,
            table: config.table,
            engine: config.engine,
            create_database: false,
            statement_timeout: None,
        }
    }

    /// Records applied migrations in this table, instead of the configured one.
    pub fn table(mut self, table: impl Into<String>) -> Self {
        self.table = table.into();
        self
    }

    /// Creates the records table with this engine clause, instead of the configured one. On a
    /// replicated cluster use a `Replicated*MergeTree` engine.
    pub fn engine(mut self, engine: impl Into<String>) -> Self {
        self.engine = engine.into();
        self
    }

    /// Creates the connection's database first when it doesn't exist.
    pub const fn create_database(mut self, create: bool) -> Self {
        self.create_database = create;
        self
    }

    /// Lets each statement take this long. By default a statement has no time limit, because
    /// stopping DDL partway is worse than waiting for it.
    pub const fn statement_timeout(mut self, timeout: Duration) -> Self {
        self.statement_timeout = Some(timeout);
        self
    }

    /// The migrations this migrator applies.
    #[must_use]
    pub const fn migrations(&self) -> &Migrations {
        &self.migrations
    }

    fn repository_error(&self, action: &'static str, source: Error) -> Error {
        MigrationError::Repository {
            table: self.table.clone(),
            action,
            source: Box::new(source),
        }
        .into()
    }

    /// Creates the database, when asked to, and the records table.
    async fn prepare(&self) -> Result<String> {
        let table = sql::path(&self.table)?;

        if self.create_database {
            // The connection's own database may not exist yet, so this runs against `default`.
            self.connection
                .with_database("default")
                .query("CREATE DATABASE IF NOT EXISTS {database:Identifier}")
                .ident("database", self.connection.database())
                .without_timeout()
                .execute()
                .await
                .map_err(|error| self.repository_error("created", error))?;
        }

        let create = format!(
            "CREATE TABLE IF NOT EXISTS {table} (\
             migration String, \
             batch UInt32, \
             checksum String, \
             statements UInt32, \
             execution_ms UInt64, \
             applied_at DateTime64(3, 'UTC') DEFAULT now64(3)\
             ) ENGINE = {} ORDER BY migration",
            self.engine
        );
        self.connection
            .query(&create)
            .without_timeout()
            .execute()
            .await
            .map_err(|error| self.repository_error("created", error))?;

        Ok(table)
    }

    /// The recorded migrations, by name. A record written twice by a retried insert reads as
    /// one.
    async fn records(&self, table: &str) -> Result<BTreeMap<String, Record>> {
        let select = format!(
            "SELECT migration, min(batch) AS first_batch, argMin(checksum, batch) AS first_checksum \
             FROM {table} GROUP BY migration ORDER BY migration"
        );
        let records: Vec<Record> = self
            .connection
            .query(&select)
            .all()
            .await
            .map_err(|error| self.repository_error("read", error))?;

        Ok(records
            .into_iter()
            .map(|record| (record.migration.clone(), record))
            .collect())
    }

    /// Runs every migration that hasn't run yet, in order, and records each one.
    ///
    /// Running it again does nothing: applied migrations are skipped.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::Migration`] when two migrations share a name, when an applied
    /// migration was edited, when a statement fails, or when the records table can't be read or
    /// written. Migrations applied before the failure stay applied and recorded.
    pub async fn run(&self) -> Result<MigrationReport> {
        self.migrations.validate()?;
        let table = self.prepare().await?;
        let records = self.records(&table).await?;

        for migration in self.migrations.iter() {
            if let Some(record) = records.get(migration.name())
                && record.checksum != migration.checksum()
            {
                return Err(MigrationError::Modified {
                    migration: migration.name().to_owned(),
                    recorded: record.checksum.clone(),
                    found: migration.checksum(),
                }
                .into());
            }
        }

        let batch = records
            .values()
            .map(|record| record.batch)
            .max()
            .unwrap_or(0)
            + 1;
        let mut report = MigrationReport {
            already_applied: records.len(),
            ..MigrationReport::default()
        };

        for migration in self
            .migrations
            .iter()
            .filter(|migration| !records.contains_key(migration.name()))
        {
            let applied = self.apply(migration, batch).await?;
            report.batch = Some(batch);
            report.applied.push(applied);
        }

        if !report.applied.is_empty() {
            // Inserts validate rows against a cached copy of the table's columns, which the
            // migrations may just have changed.
            self.connection.forget_schemas().await;
        }

        Ok(report)
    }

    async fn apply(&self, migration: &Migration, batch: u32) -> Result<AppliedMigration> {
        let started = Instant::now();
        let statements = migration.statements();

        for (index, statement) in statements.iter().enumerate() {
            let mut query = self.connection.query(statement).without_timeout();
            if let Some(timeout) = self.statement_timeout {
                query = query.timeout(timeout);
            }

            query.execute().await.map_err(|error| match error {
                Error::Query(source) => Error::from(MigrationError::Statement {
                    migration: migration.name().to_owned(),
                    statement: index + 1,
                    statements: statements.len(),
                    source,
                }),
                other => other,
            })?;
        }

        let elapsed = started.elapsed();
        let record = NewRecord {
            migration: migration.name().to_owned(),
            batch,
            checksum: migration.checksum(),
            statements: u32::try_from(statements.len()).unwrap_or(u32::MAX),
            execution_ms: u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        };
        // A record written twice reads as one, so a retry after an unknown outcome is safe.
        self.connection
            .insert::<NewRecord>(&self.table)
            .idempotency(Idempotency::AssertedByCaller)
            .retry(RetryPolicy::attempts(3))
            .send(&[record])
            .await
            .map_err(|error| self.repository_error("written", error))?;

        tracing::info!(
            target: "laravel_rust_clickhouse",
            connection = self.connection.name(),
            migration = migration.name(),
            statements = statements.len(),
            duration_ms = elapsed.as_secs_f64() * 1_000.0,
            "clickhouse migration applied",
        );

        Ok(AppliedMigration {
            name: migration.name().to_owned(),
            statements: statements.len(),
            elapsed,
        })
    }

    /// Where every migration stands, without running anything. The records table is created
    /// when it doesn't exist.
    ///
    /// # Errors
    ///
    /// Fails when the records table can't be created or read.
    pub async fn status(&self) -> Result<Vec<MigrationStatus>> {
        self.migrations.validate()?;
        let table = self.prepare().await?;
        let mut records = self.records(&table).await?;

        let mut statuses: Vec<MigrationStatus> = self
            .migrations
            .iter()
            .map(|migration| {
                let state = match records.remove(migration.name()) {
                    Some(record) if record.checksum == migration.checksum() => {
                        MigrationState::Applied {
                            batch: record.batch,
                        }
                    }
                    Some(record) => MigrationState::Modified {
                        batch: record.batch,
                    },
                    None => MigrationState::Pending,
                };

                MigrationStatus {
                    name: migration.name().to_owned(),
                    state,
                }
            })
            .collect();

        statuses.extend(records.into_values().map(|record| MigrationStatus {
            name: record.migration,
            state: MigrationState::Missing {
                batch: record.batch,
            },
        }));
        statuses.sort_by(|a, b| a.name.cmp(&b.name));

        Ok(statuses)
    }

    /// The names of the migrations that haven't run yet, in order.
    ///
    /// # Errors
    ///
    /// Fails as [`status`](Self::status) does.
    pub async fn pending(&self) -> Result<Vec<String>> {
        Ok(self
            .status()
            .await?
            .into_iter()
            .filter(|status| status.state == MigrationState::Pending)
            .map(|status| status.name)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migrations_are_ordered_by_name() {
        let migrations = Migrations::new()
            .add("2026_12_02_000000_second", "SELECT 2")
            .add("2026_12_01_000000_first", "SELECT 1");
        let names: Vec<&str> = migrations.iter().map(Migration::name).collect();

        assert_eq!(
            names,
            ["2026_12_01_000000_first", "2026_12_02_000000_second"]
        );
        migrations.validate().unwrap();
    }

    #[test]
    fn duplicate_and_empty_migrations_are_refused() {
        let duplicate = Migrations::new().add("a", "SELECT 1").add("a", "SELECT 2");
        assert!(
            matches!(duplicate.validate(), Err(MigrationError::Duplicate(name)) if name == "a")
        );

        let empty = Migrations::new().add("b", "-- nothing yet\n;");
        assert!(matches!(empty.validate(), Err(MigrationError::Empty(name)) if name == "b"));
    }

    #[test]
    fn a_checksum_ignores_line_endings_and_follows_the_sql() {
        let unix = Migration::new("a", "CREATE TABLE a (x UInt8)\nENGINE = Memory;\n");
        let windows = Migration::new("a", "CREATE TABLE a (x UInt8)\r\nENGINE = Memory;\r\n");
        let edited = Migration::new("a", "CREATE TABLE a (x UInt16)\nENGINE = Memory;\n");

        assert_eq!(unix.checksum(), windows.checksum());
        assert_ne!(unix.checksum(), edited.checksum());
        assert_eq!(unix.checksum().len(), 64);
    }
}
