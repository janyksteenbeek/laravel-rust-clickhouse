//! What each connection has read and written, and how long it took.
//!
//! Every read, command and insert is counted on its connection and emitted as a `tracing` event
//! on the `laravel_rust_clickhouse` target, at `debug` (failures at `warn`). An event carries the
//! connection, the query ID, the operation and table, the duration, and the rows and bytes. It
//! never carries a bound parameter or a row.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// What kind of work an operation was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Operation {
    /// A query that returns rows.
    Read,
    /// An insert.
    Write,
    /// A statement that returns nothing, such as DDL.
    Command,
}

impl Operation {
    /// A short, stable label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Command => "command",
        }
    }
}

/// One finished operation, as an observer sees it.
///
/// It describes the work and never its data: there's no parameter, row or SQL literal in it.
#[derive(Debug, Clone)]
pub struct QueryEvent {
    /// The name of the connection.
    pub connection: Arc<str>,
    /// The database the connection is bound to.
    pub database: Arc<str>,
    /// What kind of work it was.
    pub operation: Operation,
    /// The statement's first keyword, such as `SELECT`.
    pub statement: String,
    /// The table the statement names first, if any.
    pub table: Option<String>,
    /// The query's ID.
    pub query_id: String,
    /// How long it took, from the request to the last row or the acknowledgement.
    pub elapsed: Duration,
    /// Rows returned to the application, or rows sent.
    pub rows: u64,
    /// For a read, the bytes received from the network, which are compressed when compression is
    /// on. For a write, the uncompressed RowBinary bytes sent.
    pub bytes: u64,
    /// For a read, the bytes after decompression. Zero for a write.
    pub decoded_bytes: u64,
    /// How many times the operation was attempted. Above one only for a retried insert.
    pub attempts: u32,
    /// `None` on success, otherwise a short label such as `timeout` or the server's exception
    /// code.
    pub error: Option<String>,
}

/// Receives every finished operation, for exporting to a metrics system.
///
/// ```
/// use std::sync::atomic::{AtomicU64, Ordering};
/// use laravel_rust_clickhouse::{QueryEvent, QueryObserver};
///
/// #[derive(Default)]
/// struct RowCounter(AtomicU64);
///
/// impl QueryObserver for RowCounter {
///     fn observe(&self, event: &QueryEvent) {
///         self.0.fetch_add(event.rows, Ordering::Relaxed);
///     }
/// }
/// ```
pub trait QueryObserver: Send + Sync + 'static {
    /// Called once per operation, after it finishes. It runs inline, so it should be quick.
    fn observe(&self, event: &QueryEvent);
}

/// A connection's counters. Handles derived from one named connection share them.
#[derive(Default)]
pub(crate) struct Metrics {
    reads: AtomicU64,
    read_rows: AtomicU64,
    read_bytes: AtomicU64,
    read_decoded_bytes: AtomicU64,
    read_nanos: AtomicU64,
    writes: AtomicU64,
    written_rows: AtomicU64,
    written_bytes: AtomicU64,
    write_nanos: AtomicU64,
    write_retries: AtomicU64,
    commands: AtomicU64,
    command_nanos: AtomicU64,
    errors: AtomicU64,
}

impl Metrics {
    pub(crate) fn record(&self, event: &QueryEvent) {
        let nanos = u64::try_from(event.elapsed.as_nanos()).unwrap_or(u64::MAX);

        match event.operation {
            Operation::Read => {
                self.reads.fetch_add(1, Ordering::Relaxed);
                self.read_rows.fetch_add(event.rows, Ordering::Relaxed);
                self.read_bytes.fetch_add(event.bytes, Ordering::Relaxed);
                self.read_decoded_bytes
                    .fetch_add(event.decoded_bytes, Ordering::Relaxed);
                self.read_nanos.fetch_add(nanos, Ordering::Relaxed);
            }
            Operation::Write => {
                self.writes.fetch_add(1, Ordering::Relaxed);
                self.write_nanos.fetch_add(nanos, Ordering::Relaxed);
                self.write_retries.fetch_add(
                    u64::from(event.attempts.saturating_sub(1)),
                    Ordering::Relaxed,
                );
                if event.error.is_none() {
                    self.written_rows.fetch_add(event.rows, Ordering::Relaxed);
                    self.written_bytes.fetch_add(event.bytes, Ordering::Relaxed);
                }
            }
            Operation::Command => {
                self.commands.fetch_add(1, Ordering::Relaxed);
                self.command_nanos.fetch_add(nanos, Ordering::Relaxed);
            }
        }
        if event.error.is_some() {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn snapshot(&self) -> MetricsSnapshot {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);

        MetricsSnapshot {
            reads: load(&self.reads),
            read_rows: load(&self.read_rows),
            read_bytes: load(&self.read_bytes),
            read_decoded_bytes: load(&self.read_decoded_bytes),
            read_time: Duration::from_nanos(load(&self.read_nanos)),
            writes: load(&self.writes),
            written_rows: load(&self.written_rows),
            written_bytes: load(&self.written_bytes),
            write_time: Duration::from_nanos(load(&self.write_nanos)),
            write_retries: load(&self.write_retries),
            commands: load(&self.commands),
            command_time: Duration::from_nanos(load(&self.command_nanos)),
            errors: load(&self.errors),
        }
    }
}

impl fmt::Debug for Metrics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.snapshot().fmt(f)
    }
}

/// A connection's totals since the application started.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetricsSnapshot {
    /// Reads finished, including failed ones.
    pub reads: u64,
    /// Rows returned to the application.
    pub read_rows: u64,
    /// Bytes received from the network by reads.
    pub read_bytes: u64,
    /// Bytes of reads after decompression.
    pub read_decoded_bytes: u64,
    /// Time spent in reads, from each request to its last row.
    pub read_time: Duration,
    /// Inserts finished, including failed ones. A retried insert counts once.
    pub writes: u64,
    /// Rows the server acknowledged.
    pub written_rows: u64,
    /// Uncompressed RowBinary bytes the server acknowledged.
    pub written_bytes: u64,
    /// Time spent in inserts, including retries.
    pub write_time: Duration,
    /// Attempts beyond the first, across all inserts.
    pub write_retries: u64,
    /// Commands finished, including failed ones.
    pub commands: u64,
    /// Time spent in commands.
    pub command_time: Duration,
    /// Operations that failed.
    pub errors: u64,
}

/// What one read cost, from [`RowStream::stats`](crate::RowStream::stats) or the `*_with_stats`
/// methods.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryStats {
    /// The query's ID, as `system.query_log` records it.
    pub query_id: String,
    /// How long the query has taken so far, or took in all once the stream is finished.
    pub elapsed: Duration,
    /// Rows returned to the application.
    pub rows: u64,
    /// Bytes received from the network, which are compressed when compression is on.
    pub received_bytes: u64,
    /// Bytes after decompression.
    pub decoded_bytes: u64,
}

/// Records an event on its connection, hands it to the observer, and logs it.
///
/// `sql` is the statement as it was sent, with its placeholders. It's logged only at `debug`,
/// and only after [`sanitize`](crate::sql::sanitize) has replaced every literal with `?`.
pub(crate) fn emit(
    metrics: &Metrics,
    observer: Option<&Arc<dyn QueryObserver>>,
    event: &QueryEvent,
    sql: Option<&str>,
) {
    metrics.record(event);
    if let Some(observer) = observer {
        observer.observe(event);
    }

    let duration_ms = event.elapsed.as_secs_f64() * 1_000.0;
    let table = event.table.as_deref().unwrap_or("");
    let text = if event.error.is_none()
        && tracing::enabled!(target: "laravel_rust_clickhouse", tracing::Level::DEBUG)
    {
        sql.map(crate::sql::sanitize).unwrap_or_default()
    } else {
        String::new()
    };

    match &event.error {
        None => tracing::debug!(
            target: "laravel_rust_clickhouse",
            connection = &*event.connection,
            database = &*event.database,
            operation = event.operation.as_str(),
            statement = event.statement.as_str(),
            table,
            query_id = event.query_id.as_str(),
            duration_ms,
            rows = event.rows,
            bytes = event.bytes,
            decoded_bytes = event.decoded_bytes,
            attempts = event.attempts,
            db.query.text = text.as_str(),
            "clickhouse {}",
            event.operation.as_str(),
        ),
        Some(error) => tracing::warn!(
            target: "laravel_rust_clickhouse",
            connection = &*event.connection,
            database = &*event.database,
            operation = event.operation.as_str(),
            statement = event.statement.as_str(),
            table,
            query_id = event.query_id.as_str(),
            duration_ms,
            rows = event.rows,
            bytes = event.bytes,
            attempts = event.attempts,
            error.r#type = error.as_str(),
            "clickhouse {} failed",
            event.operation.as_str(),
        ),
    }
}
