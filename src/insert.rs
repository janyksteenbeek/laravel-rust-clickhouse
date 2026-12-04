//! Bulk inserts: one batch at a time, or through a buffer bounded by rows, bytes and time.
//!
//! # What a failed insert means
//!
//! An insert over HTTP can fail in two different ways, and they call for different handling:
//!
//! - A **known failure** ([`WriteOutcome::NotSent`] or [`WriteOutcome::Rejected`]): the rows
//!   never left, or the server refused them with an error of its own.
//! - An **unknown commit outcome** ([`WriteOutcome::Unknown`]): the rows were sent and their
//!   fate wasn't reported, because no answer came back or the server stopped the insert while
//!   it ran. They may be stored. Sending them again may store them twice.
//!
//! A batch that was never sent is retried by the [`RetryPolicy`]. A rejected batch is never
//! retried. A batch with an unknown outcome is retried only when the insert names an
//! [`Idempotency`] strategy that makes the second attempt safe.

use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use clickhouse::error::Error as ClientError;
use clickhouse::{RowOwned, RowWrite};
use futures_util::future::BoxFuture;
use serde::Serialize;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

use crate::config::reserved_setting;
use crate::connection::{BufferControl, Connection};
use crate::error::{
    Error, QueryErrorKind, Result, WriteError, WriteOutcome, classify, write_outcome,
};
use crate::metrics::{self, Operation, QueryEvent};
use crate::query::is_query_id;
use crate::size::row_binary_size;
use crate::sql;

/// A row that can be inserted: an owned type that derives [`clickhouse::Row`] and
/// `serde::Serialize`.
pub trait InsertRow: RowOwned + RowWrite + Serialize + Send + Sync + 'static {}

impl<T> InsertRow for T where T: RowOwned + RowWrite + Serialize + Send + Sync + 'static {}

/// What makes sending a batch a second time safe when the first attempt's outcome is unknown.
///
/// The default is [`Idempotency::None`]: an unknown outcome is returned to the caller and never
/// retried, because a blind retry can store every row twice.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Idempotency {
    /// No strategy. A batch with an unknown outcome isn't retried.
    #[default]
    None,
    /// Every attempt of a batch carries the same `insert_deduplication_token`, so the server
    /// drops an attempt whose rows an earlier attempt already committed.
    ///
    /// The table must deduplicate inserts: a `Replicated*MergeTree` table does by default, and a
    /// plain `MergeTree` table needs the `non_replicated_deduplication_window` setting. On a
    /// table that doesn't, the token does nothing and a retry can duplicate rows.
    DeduplicationToken,
    /// The caller states that the table makes a repeated insert harmless, for example a
    /// `ReplacingMergeTree` whose sorting key identifies a row and whose readers use `FINAL` or
    /// `argMax`.
    AssertedByCaller,
}

impl Idempotency {
    const fn retries_unknown(&self) -> bool {
        !matches!(self, Self::None)
    }
}

/// How many times a batch is sent, and how long to wait between attempts.
///
/// The policy alone retries only a batch that was never sent. To also retry a batch whose commit
/// outcome is unknown, name an [`Idempotency`] strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// The most attempts for one batch, including the first. One means no retries.
    pub max_attempts: u32,
    /// The wait before the second attempt. Each later wait is twice the one before.
    pub initial_backoff: Duration,
    /// The longest wait between attempts.
    pub max_backoff: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(2),
        }
    }
}

impl RetryPolicy {
    /// A policy that sends each batch once.
    #[must_use]
    pub const fn never() -> Self {
        Self {
            max_attempts: 1,
            initial_backoff: Duration::ZERO,
            max_backoff: Duration::ZERO,
        }
    }

    /// A policy with this many attempts and the default waits.
    #[must_use]
    pub fn attempts(max_attempts: u32) -> Self {
        Self {
            max_attempts: max_attempts.max(1),
            ..Self::default()
        }
    }

    /// Sets the wait before the second attempt and the longest wait.
    #[must_use]
    pub const fn backoff(mut self, initial: Duration, max: Duration) -> Self {
        self.initial_backoff = initial;
        self.max_backoff = max;
        self
    }

    fn wait_before(&self, attempt: u32) -> Duration {
        let doublings = attempt.saturating_sub(2).min(16);

        self.initial_backoff
            .saturating_mul(1 << doublings)
            .min(self.max_backoff)
    }
}

/// What one successful insert did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InsertReport {
    /// The query ID of the attempt the server acknowledged.
    pub query_id: String,
    /// The rows sent.
    pub rows: u64,
    /// The size of the rows as uncompressed RowBinary.
    pub bytes: u64,
    /// How many times the batch was sent. Above one means earlier attempts failed.
    pub attempts: u32,
    /// How long the insert took, including retries and the waits between them.
    pub elapsed: Duration,
    /// The deduplication token every attempt carried, when the insert used one.
    pub deduplication_token: Option<String>,
}

/// The settings of an insert that every batch shares.
#[derive(Clone)]
struct WriteOptions {
    connection: Connection,
    /// The table as the caller named it, for errors and telemetry.
    table: Arc<str>,
    /// The table quoted for SQL, or why it can't be.
    quoted_table: Result<Arc<str>>,
    idempotency: Idempotency,
    retry: RetryPolicy,
    timeout: Option<Duration>,
    settings: Vec<(String, String)>,
    problem: Option<Error>,
}

impl WriteOptions {
    fn new(connection: Connection, table: &str) -> Self {
        let timeout = connection.config().insert_timeout;

        Self {
            connection,
            table: table.into(),
            quoted_table: sql::path(table).map(Into::into),
            idempotency: Idempotency::None,
            retry: RetryPolicy::default(),
            timeout,
            settings: Vec::new(),
            problem: None,
        }
    }

    fn setting(&mut self, name: &str, value: String) {
        match reserved_setting(name) {
            Ok(()) if name == "insert_deduplication_token" => {
                self.problem.get_or_insert_with(|| {
                    Error::statement(
                        "set the deduplication token with `deduplication_token`, not as a setting",
                    )
                });
            }
            Ok(()) => self.settings.push((name.to_owned(), value)),
            Err(problem) => {
                self.problem.get_or_insert(Error::Statement(problem));
            }
        }
    }

    fn check(&self) -> Result<Arc<str>> {
        if let Some(problem) = &self.problem {
            return Err(problem.clone());
        }

        self.quoted_table.clone()
    }
}

/// One attempt's identity: which batch it belongs to and what it's called.
struct Identity {
    /// The first attempt's query ID. Later attempts append `-retryN`.
    query_id: String,
    deduplication_token: Option<String>,
}

fn generated_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// Sends one batch, retrying as the options allow, and reports the outcome once.
#[expect(
    clippy::result_large_err,
    reason = "the error is the whole account of the batch, and is stored rather than passed up a hot path"
)]
async fn send_batch<T: InsertRow>(
    options: &WriteOptions,
    quoted_table: &str,
    identity: &Identity,
    rows: &[T],
    bytes: u64,
) -> std::result::Result<InsertReport, WriteError> {
    let started = Instant::now();
    let connection = &options.connection;
    let row_count = rows.len() as u64;
    let mut attempt = 1;

    let (query_id, failure) = loop {
        let query_id = if attempt == 1 {
            identity.query_id.clone()
        } else {
            format!("{}-retry{}", identity.query_id, attempt - 1)
        };

        let (outcome, error) =
            match send_once(options, quoted_table, identity, &query_id, rows).await {
                Ok(()) => break (query_id, None),
                Err(failure) => failure,
            };

        let retriable = match outcome {
            WriteOutcome::NotSent => true,
            WriteOutcome::Rejected => false,
            WriteOutcome::Unknown => options.idempotency.retries_unknown(),
        };
        if !retriable || attempt >= options.retry.max_attempts {
            break (query_id, Some((outcome, error)));
        }

        tracing::warn!(
            target: "laravel_rust_clickhouse",
            connection = connection.name(),
            table = &*options.table,
            query_id = query_id.as_str(),
            attempt,
            outcome = outcome.as_str(),
            "a ClickHouse insert failed and is being retried",
        );
        attempt += 1;
        tokio::time::sleep(options.retry.wait_before(attempt)).await;
    };

    let elapsed = started.elapsed();
    let inner = &connection.inner;
    let mut event = QueryEvent {
        connection: Arc::clone(&inner.name),
        database: Arc::clone(&inner.database),
        operation: Operation::Write,
        statement: "INSERT".to_owned(),
        table: Some(options.table.to_string()),
        query_id: query_id.clone(),
        elapsed,
        rows: row_count,
        bytes,
        decoded_bytes: 0,
        attempts: attempt,
        error: None,
    };

    match failure {
        None => {
            metrics::emit(
                &inner.metrics,
                inner.shared.observer().as_ref(),
                &event,
                None,
            );

            Ok(InsertReport {
                query_id,
                rows: row_count,
                bytes,
                attempts: attempt,
                elapsed,
                deduplication_token: identity.deduplication_token.clone(),
            })
        }
        Some((outcome, error)) => {
            let error = WriteError::new(
                outcome,
                error,
                connection.name(),
                &options.table,
                &query_id,
                row_count,
                bytes,
                attempt,
                identity.deduplication_token.clone(),
            );
            event.error = Some(
                error
                    .code
                    .map_or_else(|| outcome.as_str().to_owned(), |code| code.to_string()),
            );
            metrics::emit(
                &inner.metrics,
                inner.shared.observer().as_ref(),
                &event,
                None,
            );

            Err(error)
        }
    }
}

/// Sends the rows in one `INSERT`, and says what a failure means for them.
async fn send_once<T: InsertRow>(
    options: &WriteOptions,
    quoted_table: &str,
    identity: &Identity,
    query_id: &str,
    rows: &[T],
) -> std::result::Result<(), (WriteOutcome, ClientError)> {
    let client = options.connection.client();

    // With validation on, this reads the table's columns once per handle. Whatever goes wrong
    // here, no row has been sent yet: a server's answer is a rejection, and anything else is an
    // insert that never left.
    let preparing = client.insert_unescaped::<T>(quoted_table);
    let prepared = match options.timeout {
        Some(limit) => tokio::time::timeout(limit, preparing)
            .await
            .unwrap_or(Err(ClientError::TimedOut)),
        None => preparing.await,
    };
    let mut insert = prepared.map_err(|error| {
        let outcome = match classify(&error).0 {
            QueryErrorKind::Network | QueryErrorKind::Timeout => WriteOutcome::NotSent,
            _ => WriteOutcome::Rejected,
        };
        (outcome, error)
    })?;

    insert = insert
        .with_timeouts(options.timeout, options.timeout)
        .with_setting("query_id", query_id);
    if let Some(token) = &identity.deduplication_token {
        insert = insert.with_setting("insert_deduplication_token", token);
    }
    for (name, value) in &options.settings {
        insert = insert.with_setting(name, value);
    }

    for row in rows {
        insert
            .write(row)
            .await
            .map_err(|error| (write_outcome(&error), error))?;
    }

    insert
        .end()
        .await
        .map_err(|error| (write_outcome(&error), error))
}

/// One `INSERT` of typed rows, started by [`Connection::insert`].
///
/// The rows are sent as RowBinary through the official client. With validation on, which is the
/// default, the row type is checked against the table's columns before anything is sent.
///
/// ```no_run
/// # #[derive(clickhouse::Row, serde::Serialize)]
/// # struct Entry { entry_id: u64 }
/// # async fn example(connection: &laravel_rust_clickhouse::Connection, entries: Vec<Entry>) -> laravel_rust_clickhouse::Result<()> {
/// use laravel_rust_clickhouse::Idempotency;
///
/// let report = connection
///     .insert::<Entry>("entries")
///     .idempotency(Idempotency::DeduplicationToken)
///     .send(&entries)
///     .await?;
///
/// println!("{} rows in {:?}", report.rows, report.elapsed);
/// # Ok(()) }
/// ```
#[must_use = "an insert does nothing until it's sent"]
pub struct Insert<T> {
    options: WriteOptions,
    query_id: Option<String>,
    deduplication_token: Option<String>,
    row: PhantomData<fn(T)>,
}

impl<T> Insert<T> {
    pub(crate) fn new(connection: Connection, table: &str) -> Self {
        Self {
            options: WriteOptions::new(connection, table),
            query_id: None,
            deduplication_token: None,
            row: PhantomData,
        }
    }

    /// Names what makes a second attempt safe when the first one's outcome is unknown.
    pub fn idempotency(mut self, idempotency: Idempotency) -> Self {
        self.options.idempotency = idempotency;
        self
    }

    /// Sends this deduplication token with every attempt, and retries an unknown outcome on its
    /// strength, as [`Idempotency::DeduplicationToken`] describes.
    ///
    /// Use it to resend a batch that failed earlier under the token it failed with, from
    /// [`WriteError::deduplication_token`].
    pub fn deduplication_token(mut self, token: impl Into<String>) -> Self {
        let token = token.into();
        if token.is_empty() || token.chars().any(char::is_control) {
            self.options.problem.get_or_insert_with(|| {
                Error::statement("a deduplication token is empty or contains a control character")
            });
        }
        self.deduplication_token = Some(token);
        self.options.idempotency = Idempotency::DeduplicationToken;
        self
    }

    /// Sets how many times the batch is sent and how long to wait between attempts.
    pub const fn retry(mut self, retry: RetryPolicy) -> Self {
        self.options.retry = retry;
        self
    }

    /// Lets sending a chunk, and waiting for the server's acknowledgement, each take this long,
    /// instead of the connection's `insert_timeout`.
    pub const fn timeout(mut self, timeout: Duration) -> Self {
        self.options.timeout = Some(timeout);
        self
    }

    /// Sets the first attempt's query ID, instead of a generated one. A retry appends `-retryN`.
    pub fn query_id(mut self, id: impl Into<String>) -> Self {
        let id = id.into();
        if !is_query_id(&id) {
            self.options.problem.get_or_insert_with(|| {
                Error::statement("a query ID is 1 to 128 letters, digits, `-`, `_`, `.` or `:`")
            });
        }
        self.query_id = Some(id);
        self
    }

    /// Sends a ClickHouse setting with this insert, such as `async_insert`.
    pub fn setting(mut self, name: &str, value: impl Into<String>) -> Self {
        self.options.setting(name, value.into());
        self
    }
}

impl<T: InsertRow> Insert<T> {
    /// Sends the rows and waits for the server to acknowledge them.
    ///
    /// An empty slice sends nothing and succeeds.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::Write`], whose [`outcome`](WriteError::outcome) says whether the rows
    /// may have been committed. Fails with [`Error::Statement`] when the insert was built
    /// wrongly or a row has no RowBinary encoding.
    pub async fn send(self, rows: &[T]) -> Result<InsertReport> {
        let quoted_table = self.options.check()?;
        let query_id = self.query_id.unwrap_or_else(generated_id);

        let mut bytes = 0;
        for row in rows {
            bytes += row_binary_size(row).map_err(|error| Error::statement(error.to_string()))?;
        }
        if rows.is_empty() {
            return Ok(InsertReport {
                query_id,
                rows: 0,
                bytes: 0,
                attempts: 0,
                elapsed: Duration::ZERO,
                deduplication_token: None,
            });
        }

        let deduplication_token = match self.options.idempotency {
            Idempotency::DeduplicationToken => {
                Some(self.deduplication_token.unwrap_or_else(generated_id))
            }
            _ => None,
        };
        let identity = Identity {
            query_id,
            deduplication_token,
        };

        Ok(send_batch(&self.options, &quoted_table, &identity, rows, bytes).await?)
    }
}

impl<T> fmt::Debug for Insert<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Insert")
            .field("connection", &self.options.connection.name())
            .field("table", &self.options.table)
            .field("idempotency", &self.options.idempotency)
            .finish_non_exhaustive()
    }
}

/// When an insert buffer sends what it holds. A batch is sent as soon as any one bound is met.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferLimits {
    /// The most rows in a batch.
    pub max_rows: u64,
    /// The most bytes in a batch, counted as uncompressed RowBinary. A single row larger than
    /// this is sent as a batch of its own.
    pub max_bytes: u64,
    /// The longest a row waits in the buffer before its batch is sent.
    pub max_interval: Duration,
}

impl Default for BufferLimits {
    fn default() -> Self {
        Self {
            max_rows: 100_000,
            max_bytes: 32 * 1024 * 1024,
            max_interval: Duration::from_secs(1),
        }
    }
}

/// Configures an [`InsertBuffer`], started by [`Connection::insert_buffer`].
#[must_use = "a builder does nothing until it's built"]
pub struct InsertBufferBuilder<T> {
    options: WriteOptions,
    limits: BufferLimits,
    row: PhantomData<fn(T)>,
}

impl<T> InsertBufferBuilder<T> {
    pub(crate) fn new(connection: Connection, table: &str) -> Self {
        Self {
            options: WriteOptions::new(connection, table),
            limits: BufferLimits::default(),
            row: PhantomData,
        }
    }

    /// Sends a batch once it holds this many rows.
    pub fn max_rows(mut self, rows: u64) -> Self {
        self.limits.max_rows = rows.max(1);
        self
    }

    /// Sends a batch once it holds this many bytes of uncompressed RowBinary.
    pub fn max_bytes(mut self, bytes: u64) -> Self {
        self.limits.max_bytes = bytes.max(1);
        self
    }

    /// Sends a batch once its oldest row has waited this long.
    pub const fn max_interval(mut self, interval: Duration) -> Self {
        self.limits.max_interval = interval;
        self
    }

    /// Sets all three bounds at once.
    pub const fn limits(mut self, limits: BufferLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Names what makes a second attempt safe when a batch's outcome is unknown. With
    /// [`Idempotency::DeduplicationToken`], each batch gets a token of its own that all its
    /// attempts share.
    pub fn idempotency(mut self, idempotency: Idempotency) -> Self {
        self.options.idempotency = idempotency;
        self
    }

    /// Sets how many times a batch is sent and how long to wait between attempts.
    pub const fn retry(mut self, retry: RetryPolicy) -> Self {
        self.options.retry = retry;
        self
    }

    /// Lets sending a chunk, and waiting for the server's acknowledgement, each take this long,
    /// instead of the connection's `insert_timeout`.
    pub const fn timeout(mut self, timeout: Duration) -> Self {
        self.options.timeout = Some(timeout);
        self
    }

    /// Sends a ClickHouse setting with every batch.
    pub fn setting(mut self, name: &str, value: impl Into<String>) -> Self {
        self.options.setting(name, value.into());
        self
    }
}

impl<T: InsertRow> InsertBufferBuilder<T> {
    /// Builds the buffer and starts the timer that enforces
    /// [`max_interval`](BufferLimits::max_interval). It must be called inside a Tokio runtime.
    ///
    /// The buffer is registered with the [`ClickHouseManager`](crate::ClickHouseManager), which
    /// flushes it on the `clickhouse:flush` tick and closes it at shutdown.
    ///
    /// # Errors
    ///
    /// Fails when the table's name can't be quoted, a setting is reserved, or the manager has
    /// been shut down.
    pub fn build(self) -> Result<InsertBuffer<T>> {
        let quoted_table = self.options.check()?;
        let wake_timer = Arc::new(Notify::new());

        let core = Arc::new(Core {
            id: generated_id(),
            quoted_table,
            limits: self.limits,
            state: tokio::sync::Mutex::new(Batch::default()),
            in_flight: Arc::new(Semaphore::new(1)),
            failure: Mutex::new(None),
            closed: AtomicBool::new(false),
            sequence: AtomicU64::new(0),
            totals: Totals::default(),
            wake_timer: Arc::clone(&wake_timer),
            options: self.options,
        });

        let control: Arc<dyn BufferControl> = Arc::clone(&core) as _;
        core.options
            .connection
            .inner
            .shared
            .register(Arc::downgrade(&control))?;
        tokio::spawn(run_timer(
            Arc::downgrade(&core),
            wake_timer,
            core.limits.max_interval,
        ));

        Ok(InsertBuffer { core })
    }
}

/// The rows collected since the last batch was sent.
struct Batch<T> {
    rows: Vec<T>,
    bytes: u64,
    /// When the first row arrived.
    opened_at: Option<Instant>,
}

impl<T> Default for Batch<T> {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            bytes: 0,
            opened_at: None,
        }
    }
}

impl<T> Batch<T> {
    fn is_full(&self, limits: &BufferLimits) -> bool {
        self.rows.len() as u64 >= limits.max_rows || self.bytes >= limits.max_bytes
    }

    /// Whether another row of `bytes` fits without passing the byte bound.
    fn has_room_for(&self, bytes: u64, limits: &BufferLimits) -> bool {
        self.rows.is_empty() || (!self.is_full(limits) && self.bytes + bytes <= limits.max_bytes)
    }
}

#[derive(Default)]
struct Totals {
    flushes: AtomicU64,
    failed_flushes: AtomicU64,
    written_rows: AtomicU64,
    written_bytes: AtomicU64,
    buffered_rows: AtomicU64,
    buffered_bytes: AtomicU64,
}

/// What an insert buffer has done and what it still holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BufferStats {
    /// Rows waiting in the buffer for the next batch.
    pub buffered_rows: u64,
    /// The size of the waiting rows as uncompressed RowBinary.
    pub buffered_bytes: u64,
    /// Batches the server acknowledged.
    pub flushes: u64,
    /// Batches that failed after their retries.
    pub failed_flushes: u64,
    /// Rows the server acknowledged.
    pub written_rows: u64,
    /// Uncompressed RowBinary bytes the server acknowledged.
    pub written_bytes: u64,
}

/// A batch that failed, with its rows, taken from a buffer by [`InsertBuffer::take_failed`].
pub struct FailedBatch<T> {
    /// Why the batch failed, and whether its rows may have been committed.
    pub error: WriteError,
    /// The rows of the batch, in the order they were written.
    pub rows: Vec<T>,
}

impl<T> fmt::Debug for FailedBatch<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The rows are data, so only their number is shown.
        f.debug_struct("FailedBatch")
            .field("error", &self.error)
            .field("rows", &self.rows.len())
            .finish()
    }
}

struct Core<T> {
    /// Identifies this buffer in its batches' query IDs and deduplication tokens.
    id: String,
    options: WriteOptions,
    quoted_table: Arc<str>,
    limits: BufferLimits,
    /// The batch being filled. Writers queue on this lock, which is how backpressure reaches
    /// them.
    state: tokio::sync::Mutex<Batch<T>>,
    /// One permit: held by the batch being sent. A full buffer waits for it before it seals the
    /// next batch, so at most two batches are ever in memory.
    in_flight: Arc<Semaphore>,
    /// The batch that failed. While it's here the buffer refuses rows and sends nothing.
    failure: Mutex<Option<FailedBatch<T>>>,
    closed: AtomicBool,
    sequence: AtomicU64,
    totals: Totals,
    wake_timer: Arc<Notify>,
}

impl<T: InsertRow> Core<T> {
    fn failed(&self) -> Result<()> {
        match &*self.failure.lock().unwrap_or_else(PoisonError::into_inner) {
            Some(failed) => Err(failed.error.clone().into()),
            None => Ok(()),
        }
    }

    fn accepts_rows(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Closed("insert buffer"));
        }

        self.failed()
    }

    /// Takes the open batch out of the buffer and sends it on a task of its own, so a caller
    /// that goes away can't abandon rows it already handed over.
    fn dispatch(
        self: &Arc<Self>,
        state: &mut Batch<T>,
        permit: OwnedSemaphorePermit,
    ) -> tokio::task::JoinHandle<std::result::Result<InsertReport, WriteError>> {
        let batch = std::mem::take(state);
        self.totals.buffered_rows.store(0, Ordering::Relaxed);
        self.totals.buffered_bytes.store(0, Ordering::Relaxed);

        let core = Arc::clone(self);
        tokio::spawn(async move {
            let result = core.send(batch).await;
            drop(permit);
            if result.is_ok() {
                core.dispatch_if_full();
            }

            result
        })
    }

    /// Sends the open batch if it filled up while the previous one was on its way and no writer
    /// has come back since to send it.
    fn dispatch_if_full(self: &Arc<Self>) {
        // A writer that holds the lock sends the batch itself, so there's nothing to wait for.
        let Ok(mut state) = self.state.try_lock() else {
            return;
        };
        if state.is_full(&self.limits)
            && self.failed().is_ok()
            && let Ok(permit) = Arc::clone(&self.in_flight).try_acquire_owned()
        {
            drop(self.dispatch(&mut state, permit));
        }
    }

    #[expect(
        clippy::result_large_err,
        reason = "the error is the whole account of the batch, and is stored rather than passed up a hot path"
    )]
    async fn send(&self, batch: Batch<T>) -> std::result::Result<InsertReport, WriteError> {
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        let name = format!("{}-{sequence}", self.id);
        let identity = Identity {
            deduplication_token: matches!(
                self.options.idempotency,
                Idempotency::DeduplicationToken
            )
            .then(|| name.clone()),
            query_id: name,
        };

        match send_batch(
            &self.options,
            &self.quoted_table,
            &identity,
            &batch.rows,
            batch.bytes,
        )
        .await
        {
            Ok(report) => {
                self.totals.flushes.fetch_add(1, Ordering::Relaxed);
                self.totals
                    .written_rows
                    .fetch_add(report.rows, Ordering::Relaxed);
                self.totals
                    .written_bytes
                    .fetch_add(report.bytes, Ordering::Relaxed);
                Ok(report)
            }
            Err(error) => {
                self.totals.failed_flushes.fetch_add(1, Ordering::Relaxed);
                *self.failure.lock().unwrap_or_else(PoisonError::into_inner) = Some(FailedBatch {
                    error: error.clone(),
                    rows: batch.rows,
                });
                Err(error)
            }
        }
    }

    /// Sends what's buffered and waits for the answer. Also waits for a batch already on its
    /// way, so a clean return means nothing this buffer was given is unacknowledged.
    async fn flush_now(self: &Arc<Self>) -> Result<()> {
        let mut state = self.state.lock().await;
        let permit = self.acquire().await?;
        self.failed()?;
        if state.rows.is_empty() {
            return Ok(());
        }
        let sending = self.dispatch(&mut state, permit);
        drop(state);

        match sending.await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) => Err(error.into()),
            // The task only ends without a result if it panicked or the runtime is going away.
            Err(_) => Err(Error::Closed("insert buffer")),
        }
    }

    async fn acquire(&self) -> Result<OwnedSemaphorePermit> {
        Arc::clone(&self.in_flight)
            .acquire_owned()
            .await
            .map_err(|_| Error::Closed("insert buffer"))
    }
}

impl<T: InsertRow> BufferControl for Core<T> {
    fn flush(self: Arc<Self>) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move { self.flush_now().await })
    }

    fn close(self: Arc<Self>) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move {
            self.closed.store(true, Ordering::Release);
            self.wake_timer.notify_one();
            self.flush_now().await
        })
    }
}

impl<T> Drop for Core<T> {
    fn drop(&mut self) {
        self.wake_timer.notify_one();

        let unsent = self.state.get_mut().rows.len()
            + self
                .failure
                .get_mut()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .map_or(0, |failed| failed.rows.len());
        if unsent > 0 {
            tracing::error!(
                target: "laravel_rust_clickhouse",
                connection = self.options.connection.name(),
                table = &*self.options.table,
                rows = unsent,
                "a ClickHouse insert buffer was dropped with unsent rows: call `close` before dropping it",
            );
        }
    }
}

/// Enforces the time bound: sends the open batch once its oldest row has waited long enough.
///
/// The task holds the buffer weakly, so it ends when the last handle is dropped.
async fn run_timer<T: InsertRow>(
    core: std::sync::Weak<Core<T>>,
    wake: Arc<Notify>,
    max_interval: Duration,
) {
    loop {
        let deadline = {
            let Some(core) = core.upgrade() else { return };
            if core.closed.load(Ordering::Acquire) {
                return;
            }
            let opened_at = core.state.lock().await.opened_at;
            opened_at.map(|opened_at| opened_at + max_interval)
        };

        match deadline {
            // Nothing is buffered: sleep until the first row arrives.
            None => wake.notified().await,
            Some(deadline) => {
                tokio::select! {
                    () = tokio::time::sleep_until(deadline.into()) => {}
                    () = wake.notified() => continue,
                }

                let Some(core) = core.upgrade() else { return };
                let mut state = core.state.lock().await;
                let is_due = state
                    .opened_at
                    .is_some_and(|opened_at| opened_at.elapsed() >= max_interval);
                if !is_due || core.failed().is_err() {
                    if !is_due {
                        continue;
                    }
                    // A failed buffer sends nothing until its failure is taken. Wait to be woken.
                    drop(state);
                    drop(core);
                    wake.notified().await;
                    continue;
                }
                let Ok(permit) = core.acquire().await else {
                    return;
                };
                if core.failed().is_ok() && !state.rows.is_empty() {
                    // The outcome is kept in the buffer and returned by the next write, flush or
                    // close, and `send_batch` has already logged it.
                    drop(core.dispatch(&mut state, permit));
                }
            }
        }
    }
}

/// Collects rows and sends them in batches bounded by rows, bytes and time.
///
/// The buffer is a cheap handle: clone it into every task that writes to the table.
///
/// # Bounds and backpressure
///
/// A batch is sent as soon as it reaches [`max_rows`](BufferLimits::max_rows) or
/// [`max_bytes`](BufferLimits::max_bytes), or once its oldest row has waited
/// [`max_interval`](BufferLimits::max_interval). One batch is sent at a time. While it's on its
/// way the buffer fills the next one, and when that is full too, [`write`](Self::write) waits
/// until the first is acknowledged. So the buffer holds at most two batches, and a slow server
/// slows its writers down instead of growing the process.
///
/// # Errors
///
/// A batch is sent in the background, so its failure can't be returned by the `write` that
/// filled it. The failure is kept: the next [`write`](Self::write), [`flush`](Self::flush) and
/// [`close`](Self::close) all return it, and the buffer sends nothing more until
/// [`take_failed`](Self::take_failed) hands the failed rows back. Nothing is dropped silently.
///
/// Always [`close`](Self::close) a buffer, or [`flush`](Self::flush) it, before its last handle
/// goes away: that final call is where the last batch's outcome is reported.
///
/// ```no_run
/// # #[derive(clickhouse::Row, serde::Serialize)]
/// # struct Entry { entry_id: u64 }
/// # async fn example(connection: &laravel_rust_clickhouse::Connection, entries: Vec<Entry>) -> laravel_rust_clickhouse::Result<()> {
/// use std::time::Duration;
///
/// let buffer = connection
///     .insert_buffer::<Entry>("entries")
///     .max_rows(50_000)
///     .max_bytes(16 * 1024 * 1024)
///     .max_interval(Duration::from_millis(500))
///     .build()?;
///
/// for entry in entries {
///     buffer.write(entry).await?;
/// }
/// buffer.close().await?;
/// # Ok(()) }
/// ```
pub struct InsertBuffer<T> {
    core: Arc<Core<T>>,
}

impl<T> Clone for InsertBuffer<T> {
    fn clone(&self) -> Self {
        Self {
            core: Arc::clone(&self.core),
        }
    }
}

impl<T: InsertRow> InsertBuffer<T> {
    /// Adds a row to the buffer. When the buffer is full and a batch is still on its way, this
    /// waits for that batch: that's the backpressure.
    ///
    /// Dropping the returned future before it finishes leaves the row out of the buffer.
    ///
    /// # Errors
    ///
    /// Fails with the error of an earlier batch when one failed, with [`Error::Closed`] after
    /// [`close`](Self::close), and with [`Error::Statement`] when the row has no RowBinary
    /// encoding. In every case the row isn't buffered.
    pub async fn write(&self, row: T) -> Result<()> {
        let core = &self.core;
        core.accepts_rows()?;
        let bytes = row_binary_size(&row).map_err(|error| Error::statement(error.to_string()))?;

        let mut state = core.state.lock().await;
        core.accepts_rows()?;

        if !state.has_room_for(bytes, &core.limits) {
            let permit = core.acquire().await?;
            // The batch that was on its way may have failed while this waited.
            core.accepts_rows()?;
            drop(core.dispatch(&mut state, permit));
        }

        // From here to the return there's no await, so a row is either out or fully in.
        if state.rows.is_empty() {
            state.opened_at = Some(Instant::now());
            core.wake_timer.notify_one();
        }
        state.rows.push(row);
        state.bytes += bytes;
        core.totals
            .buffered_rows
            .store(state.rows.len() as u64, Ordering::Relaxed);
        core.totals
            .buffered_bytes
            .store(state.bytes, Ordering::Relaxed);

        if state.is_full(&core.limits)
            && let Ok(permit) = Arc::clone(&core.in_flight).try_acquire_owned()
        {
            drop(core.dispatch(&mut state, permit));
        }

        Ok(())
    }

    /// Adds every row of an iterator, as [`write`](Self::write) does.
    ///
    /// # Errors
    ///
    /// Stops at the first row that fails, as [`write`](Self::write) describes. The rows before
    /// it are buffered.
    pub async fn write_all(&self, rows: impl IntoIterator<Item = T>) -> Result<()> {
        for row in rows {
            self.write(row).await?;
        }

        Ok(())
    }

    /// Sends what's buffered now, and waits until the server has acknowledged every row the
    /// buffer was given.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::Write`] when this batch or an earlier one failed. Its
    /// [`outcome`](WriteError::outcome) says whether the rows may have been committed, and
    /// [`take_failed`](Self::take_failed) returns them.
    pub async fn flush(&self) -> Result<()> {
        self.core.flush_now().await
    }

    /// Flushes the buffer and refuses further rows. Closing twice is fine.
    ///
    /// # Errors
    ///
    /// Fails as [`flush`](Self::flush) does. After a failure, take the failed rows with
    /// [`take_failed`](Self::take_failed) and close again to send whatever was still waiting.
    pub async fn close(&self) -> Result<()> {
        self.core.closed.store(true, Ordering::Release);
        self.core.wake_timer.notify_one();

        self.core.flush_now().await
    }

    /// Takes the failed batch out of the buffer, which lets the buffer send again.
    ///
    /// What to do with the rows depends on the error's [`outcome`](WriteError::outcome). After a
    /// known failure they can be written again. After an unknown outcome they may already be
    /// stored: resend them only in a way that's idempotent, such as a one-shot
    /// [`insert`](Connection::insert) with the failed batch's
    /// [`deduplication_token`](WriteError::deduplication_token).
    #[must_use]
    pub fn take_failed(&self) -> Option<FailedBatch<T>> {
        let failed = self
            .core
            .failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        self.core.wake_timer.notify_one();

        failed
    }

    /// Whether [`close`](Self::close) has been called, on this handle or by the manager's
    /// shutdown.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.core.closed.load(Ordering::Acquire)
    }

    /// The buffer's bounds.
    #[must_use]
    pub fn limits(&self) -> BufferLimits {
        self.core.limits
    }

    /// What the buffer has done and what it still holds.
    #[must_use]
    pub fn stats(&self) -> BufferStats {
        let totals = &self.core.totals;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);

        BufferStats {
            buffered_rows: load(&totals.buffered_rows),
            buffered_bytes: load(&totals.buffered_bytes),
            flushes: load(&totals.flushes),
            failed_flushes: load(&totals.failed_flushes),
            written_rows: load(&totals.written_rows),
            written_bytes: load(&totals.written_bytes),
        }
    }
}

impl<T> fmt::Debug for InsertBuffer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InsertBuffer")
            .field("connection", &self.core.options.connection.name())
            .field("table", &self.core.options.table)
            .field("limits", &self.core.limits)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waits_double_up_to_the_maximum() {
        let policy = RetryPolicy::attempts(6)
            .backoff(Duration::from_millis(100), Duration::from_millis(500));

        assert_eq!(policy.wait_before(2), Duration::from_millis(100));
        assert_eq!(policy.wait_before(3), Duration::from_millis(200));
        assert_eq!(policy.wait_before(4), Duration::from_millis(400));
        assert_eq!(policy.wait_before(5), Duration::from_millis(500));
        assert_eq!(RetryPolicy::never().max_attempts, 1);
        assert_eq!(RetryPolicy::attempts(0).max_attempts, 1);
    }

    #[test]
    fn only_a_named_strategy_retries_an_unknown_outcome() {
        assert!(!Idempotency::default().retries_unknown());
        assert!(Idempotency::DeduplicationToken.retries_unknown());
        assert!(Idempotency::AssertedByCaller.retries_unknown());
    }

    #[test]
    fn a_batch_is_full_at_either_bound() {
        let limits = BufferLimits {
            max_rows: 2,
            max_bytes: 10,
            max_interval: Duration::from_secs(1),
        };
        let mut batch = Batch::<u8>::default();

        // An empty batch takes any row, even one over the byte bound.
        assert!(batch.has_room_for(100, &limits));

        batch.rows.push(1);
        batch.bytes = 6;
        assert!(!batch.is_full(&limits));
        assert!(batch.has_room_for(4, &limits));
        assert!(!batch.has_room_for(5, &limits));

        batch.rows.push(2);
        assert!(batch.is_full(&limits));
        assert!(!batch.has_room_for(1, &limits));
    }
}
