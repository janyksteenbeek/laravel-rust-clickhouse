//! Parameterized statements, typed reads, and the row stream.

use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use clickhouse::error::Error as ClientError;
use clickhouse::query::RowCursor;
use clickhouse::{RowOwned, RowRead};
use futures_util::Stream;
use serde::Serialize;

use crate::config::reserved_setting;
use crate::connection::Connection;
use crate::error::{Error, QueryError, QueryErrorKind, Result};
use crate::metrics::{self, Operation, QueryEvent, QueryStats};
use crate::sql;

/// How long a `KILL QUERY` may take before it's given up on.
const KILL_TIMEOUT: Duration = Duration::from_secs(5);

/// A parameterized statement, bound to the [`Connection`] that started it.
///
/// Values are written in the SQL as `{name:Type}` placeholders and bound with
/// [`param`](Self::param). They travel beside the statement and the server substitutes them, so a
/// value is never part of the SQL text. A name that must vary, such as a table chosen at run
/// time, is written as `{name:Identifier}` and bound with [`ident`](Self::ident): the server
/// treats it as a name and never as a value.
///
/// Every query has an ID, generated unless [`query_id`](Self::query_id) sets one. It's the ID in
/// `system.query_log`, in this crate's log lines, and what [`CancelHandle`] cancels by.
#[must_use = "a query does nothing until it's executed or fetched"]
pub struct Query {
    connection: Connection,
    inner: clickhouse::query::Query,
    sql: Arc<str>,
    query_id: String,
    timeout: Option<Duration>,
    sets_max_execution_time: bool,
    problem: Option<Error>,
}

impl Query {
    pub(crate) fn new(connection: Connection, sql: &str) -> Self {
        let config = connection.config();
        let timeout = config.query_timeout;
        let sets_max_execution_time = config.settings.contains_key("max_execution_time");
        // `query_raw` sends the text as it is: a `?` stays a question mark, and the only way to
        // put a value in is a server-side parameter.
        let inner = connection.client().query_raw(sql);

        Self {
            connection,
            inner,
            sql: sql.into(),
            query_id: uuid::Uuid::new_v4().simple().to_string(),
            timeout,
            sets_max_execution_time,
            problem: None,
        }
    }

    /// Binds a value to the `{name:Type}` placeholder.
    ///
    /// The type in the placeholder says how the server reads the value: `{id:UInt64}`,
    /// `{amount:Decimal(18, 4)}`, `{ids:Array(UUID)}`, `{note:Nullable(String)}`. Numbers, strings,
    /// booleans, `Option`, `Vec` and tuples serialize as you'd expect, and `None` is `NULL`.
    /// For an exact decimal, a UUID or a timestamp, bind its text, such as `"12.3400"`, and let
    /// the placeholder's type parse it.
    pub fn param(mut self, name: &str, value: impl Serialize) -> Self {
        if !is_parameter_name(name) {
            return self.fail(Error::statement(format!(
                "`{name}` isn't a parameter name: use letters, digits and underscores, not starting with a digit"
            )));
        }
        self.inner = self.inner.param(name, value);
        self
    }

    /// Binds a name, such as a table or a column, to the `{name:Identifier}` placeholder.
    ///
    /// The server substitutes it as an identifier, so it can't be read as a value or as SQL.
    pub fn ident(self, name: &str, identifier: &str) -> Self {
        if identifier.is_empty() || identifier.chars().any(char::is_control) {
            return self.fail(Error::statement(format!(
                "the identifier bound to `{name}` is empty or contains a control character"
            )));
        }
        self.param(name, identifier)
    }

    /// Sets the query's ID, instead of a generated one. It must be unique among running queries.
    ///
    /// An ID is 1 to 128 letters, digits, `-`, `_`, `.` or `:`.
    pub fn query_id(mut self, id: impl Into<String>) -> Self {
        let id = id.into();
        if !is_query_id(&id) {
            return self.fail(Error::statement(
                "a query ID is 1 to 128 letters, digits, `-`, `_`, `.` or `:`",
            ));
        }
        self.query_id = id;
        self
    }

    /// The query's ID.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.query_id
    }

    /// Lets the query take this long, instead of the connection's `query_timeout`.
    ///
    /// For [`execute`](Self::execute), [`scalar`](Self::scalar), [`one`](Self::one),
    /// [`optional`](Self::optional) and [`all`](Self::all), the limit is on the whole query. For
    /// [`stream`](Self::stream) it's on the wait for each row, since how fast rows are consumed
    /// is up to the caller. A query that times out is also killed on the server.
    pub const fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Lets the query run without a time limit.
    pub const fn without_timeout(mut self) -> Self {
        self.timeout = None;
        self
    }

    /// Sends a ClickHouse setting with this query only.
    pub fn setting(mut self, name: &str, value: impl Into<String>) -> Self {
        if let Err(problem) = reserved_setting(name) {
            return self.fail(Error::Statement(problem));
        }
        if name == "max_execution_time" {
            self.sets_max_execution_time = true;
        }
        self.inner = self.inner.with_setting(name, value);
        self
    }

    /// A handle that cancels this query from another task, once it's running.
    #[must_use]
    pub fn cancel_handle(&self) -> CancelHandle {
        CancelHandle {
            connection: self.connection.clone(),
            query_id: self.query_id.clone(),
        }
    }

    /// The statement as it's sent, with its placeholders and without any bound value.
    #[must_use]
    pub fn sql(&self) -> &str {
        &self.sql
    }

    fn fail(mut self, error: Error) -> Self {
        self.problem.get_or_insert(error);
        self
    }

    /// Splits the query into what runs and what describes the run.
    ///
    /// With `limit_on_server`, the timeout is also sent as the server's `max_execution_time`.
    /// That's right when the timeout bounds the whole query, and wrong for a stream, whose
    /// timeout bounds the wait for each row while the query runs as long as it's being read.
    fn prepare(
        self,
        operation: Operation,
        limit_on_server: bool,
    ) -> Result<(clickhouse::query::Query, Run, Option<Duration>)> {
        if let Some(problem) = self.problem {
            return Err(problem);
        }

        let mut inner = self.inner.with_setting("query_id", &self.query_id);
        if let Some(timeout) = self.timeout
            && limit_on_server
            && self.connection.config().server_side_timeout
            && !self.sets_max_execution_time
        {
            // Whole seconds, rounded up, so the client's own limit is the one that fires first.
            let seconds = timeout.as_secs() + u64::from(timeout.subsec_nanos() > 0);
            inner = inner.with_setting("max_execution_time", seconds.max(1).to_string());
        }

        let run = Run {
            connection: self.connection,
            sql: self.sql,
            query_id: self.query_id,
            operation,
            started: Instant::now(),
            reported: false,
        };

        Ok((inner, run, self.timeout))
    }

    /// Runs a statement that returns nothing, such as DDL or `ALTER`.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::Query`] when the server rejects the statement, the connection fails,
    /// or the timeout passes.
    pub async fn execute(self) -> Result<()> {
        let (inner, mut run, timeout) = self.prepare(Operation::Command, true)?;

        let outcome = match timeout {
            Some(limit) => tokio::time::timeout(limit, inner.execute()).await.ok(),
            None => Some(inner.execute().await),
        };

        match outcome {
            Some(Ok(())) => {
                run.report(0, 0, 0, None);
                Ok(())
            }
            Some(Err(error)) => Err(run.fail(error, 0).into()),
            None => Err(run.timed_out(0).into()),
        }
    }

    /// Runs the query and returns its single value, such as a `count()`.
    ///
    /// With validation on, which is the default, `T` must match the column's type: `UInt64` is
    /// `u64`, `Nullable(String)` is `Option<String>`.
    ///
    /// # Errors
    ///
    /// Fails as [`one`](Self::one) does.
    pub async fn scalar<T>(self) -> Result<T>
    where
        T: RowOwned + RowRead,
    {
        self.one().await
    }

    /// Runs the query and returns its first row.
    ///
    /// # Errors
    ///
    /// Fails with a [`QueryErrorKind::RowNotFound`] error when the query returns no rows, and as
    /// [`all`](Self::all) does otherwise.
    pub async fn one<T>(self) -> Result<T>
    where
        T: RowOwned + RowRead,
    {
        let connection = self.connection.clone();
        let query_id = self.query_id.clone();

        self.optional().await?.ok_or_else(|| {
            QueryError::new(QueryErrorKind::RowNotFound, connection.name(), &query_id).into()
        })
    }

    /// Runs the query and returns its first row, or `None` when it returns no rows.
    ///
    /// # Errors
    ///
    /// Fails as [`all`](Self::all) does.
    pub async fn optional<T>(self) -> Result<Option<T>>
    where
        T: RowOwned + RowRead,
    {
        let (mut stream, timeout) = self.open::<T>(true)?;

        let first = match timeout {
            Some(limit) => match tokio::time::timeout(limit, stream.try_next()).await {
                Ok(row) => row,
                Err(_) => Err(stream.time_out()),
            },
            None => stream.try_next().await,
        }?;
        // The rest of the result, if any, isn't wanted: that's a finished read, not a failure.
        stream.finish(None);

        Ok(first)
    }

    /// Runs the query and collects every row.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::Query`] when the server rejects the query, a row doesn't decode into
    /// `T`, the connection fails, or the timeout passes.
    pub async fn all<T>(self) -> Result<Vec<T>>
    where
        T: RowOwned + RowRead,
    {
        self.all_with_stats().await.map(|(rows, _)| rows)
    }

    /// Runs the query and collects every row, with what the read cost.
    ///
    /// # Errors
    ///
    /// Fails as [`all`](Self::all) does.
    pub async fn all_with_stats<T>(self) -> Result<(Vec<T>, QueryStats)>
    where
        T: RowOwned + RowRead,
    {
        async fn collect<T: RowOwned + RowRead>(stream: &mut RowStream<T>) -> Result<Vec<T>> {
            let mut rows = Vec::new();
            while let Some(row) = stream.try_next().await? {
                rows.push(row);
            }
            Ok(rows)
        }

        let (mut stream, timeout) = self.open::<T>(true)?;
        let rows = match timeout {
            Some(limit) => match tokio::time::timeout(limit, collect(&mut stream)).await {
                Ok(rows) => rows,
                Err(_) => Err(stream.time_out()),
            },
            None => collect(&mut stream).await,
        }?;

        Ok((rows, stream.stats()))
    }

    /// Runs the query and returns its rows as a stream, decoding each as it arrives.
    ///
    /// The whole result is never held in memory, and the server is slowed down when the consumer
    /// is: unread rows wait in the socket. The timeout limits the wait for each row, so a stream
    /// may run for as long as it's being read. To bound the whole query on the server as well,
    /// set `max_execution_time` with [`setting`](Self::setting).
    ///
    /// A stream can fail after it has yielded rows, when the server hits an error or a limit
    /// partway through. That error is an item of the stream, and its
    /// [`rows_yielded`](QueryError::rows_yielded) says how many rows came before it. A stream
    /// that ends with `None` is complete.
    ///
    /// # Errors
    ///
    /// Fails when the query was built wrongly. Errors from the server arrive as items.
    pub fn stream<T>(self) -> Result<RowStream<T>>
    where
        T: RowOwned + RowRead,
    {
        let (mut stream, timeout) = self.open::<T>(false)?;
        stream.idle_timeout = timeout;

        Ok(stream)
    }

    /// Sends the query and returns the stream of its rows, without any time limit of its own.
    fn open<T>(self, limit_on_server: bool) -> Result<(RowStream<T>, Option<Duration>)>
    where
        T: RowOwned + RowRead,
    {
        let (inner, mut run, timeout) = self.prepare(Operation::Read, limit_on_server)?;
        let cursor = match inner.fetch::<T>() {
            Ok(cursor) => cursor,
            Err(error) => return Err(run.fail(error, 0).into()),
        };

        Ok((
            RowStream {
                cursor: Some(Box::pin(cursor)),
                run,
                rows: 0,
                received_bytes: 0,
                decoded_bytes: 0,
                elapsed: None,
                idle_timeout: None,
                idle: None,
                idle_armed: false,
            },
            timeout,
        ))
    }
}

impl fmt::Debug for Query {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The bound values live in the official client's query and are deliberately not shown.
        f.debug_struct("Query")
            .field("connection", &self.connection.name())
            .field("sql", &self.sql)
            .field("query_id", &self.query_id)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

fn is_parameter_name(name: &str) -> bool {
    let mut bytes = name.bytes();

    bytes
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

pub(crate) fn is_query_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
}

/// Cancels a query by its ID, from any task.
///
/// Cancelling asks the server to stop the query with `KILL QUERY`. The running query then fails
/// with a [`QueryErrorKind::Cancelled`] error where it's being awaited. Cancelling a query that
/// has finished, or hasn't started, does nothing.
#[derive(Clone)]
pub struct CancelHandle {
    connection: Connection,
    query_id: String,
}

impl CancelHandle {
    /// The ID of the query this handle cancels.
    #[must_use]
    pub fn query_id(&self) -> &str {
        &self.query_id
    }

    /// Asks the server to stop the query, and returns once the server has the request.
    ///
    /// # Errors
    ///
    /// Fails when the `KILL QUERY` itself can't be run, such as when the server is unreachable.
    pub async fn cancel(&self) -> Result<()> {
        kill(&self.connection, &self.query_id).await
    }
}

impl fmt::Debug for CancelHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancelHandle")
            .field("connection", &self.connection.name())
            .field("query_id", &self.query_id)
            .finish()
    }
}

/// Runs `KILL QUERY` for a query ID, which only ever holds characters [`is_query_id`] allows.
pub(crate) async fn kill(connection: &Connection, query_id: &str) -> Result<()> {
    debug_assert!(is_query_id(query_id));

    let kill_id = format!("{query_id}-kill");
    let statement = format!("KILL QUERY WHERE query_id = '{query_id}' ASYNC");
    let killing = connection
        .client()
        .query_raw(&statement)
        .with_setting("query_id", &kill_id)
        .execute();

    match tokio::time::timeout(KILL_TIMEOUT, killing).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(QueryError::from_client(error, connection.name(), &kill_id).into()),
        Err(_) => Err(QueryError::new(QueryErrorKind::Timeout, connection.name(), &kill_id).into()),
    }
}

/// One statement's run: who ran it, when it started, and whether it has been reported.
pub(crate) struct Run {
    connection: Connection,
    sql: Arc<str>,
    query_id: String,
    operation: Operation,
    started: Instant,
    reported: bool,
}

impl Run {
    /// Counts the run and logs it, once.
    fn report(
        &mut self,
        rows: u64,
        bytes: u64,
        decoded_bytes: u64,
        error: Option<String>,
    ) -> Duration {
        let elapsed = self.started.elapsed();
        if std::mem::replace(&mut self.reported, true) {
            return elapsed;
        }

        let (statement, table) = sql::summarize(&self.sql);
        let inner = &self.connection.inner;
        let event = QueryEvent {
            connection: Arc::clone(&inner.name),
            database: Arc::clone(&inner.database),
            operation: self.operation,
            statement,
            table,
            query_id: self.query_id.clone(),
            elapsed,
            rows,
            bytes,
            decoded_bytes,
            attempts: 1,
            error,
        };
        metrics::emit(
            &inner.metrics,
            inner.shared.observer().as_ref(),
            &event,
            Some(&self.sql),
        );

        elapsed
    }

    fn fail(&mut self, error: ClientError, rows: u64) -> QueryError {
        let error =
            QueryError::from_client(error, self.connection.name(), &self.query_id).after_rows(rows);
        self.report(rows, 0, 0, Some(error.error_type()));

        error
    }

    /// Reports a client-side timeout and, unless configured otherwise, kills the query on the
    /// server so it stops using resources nobody is waiting for.
    fn timed_out(&mut self, rows: u64) -> QueryError {
        let error = QueryError::new(
            QueryErrorKind::Timeout,
            self.connection.name(),
            &self.query_id,
        )
        .after_rows(rows);
        self.report(rows, 0, 0, Some(error.error_type()));

        if self.connection.config().kill_on_timeout {
            let connection = self.connection.clone();
            let query_id = self.query_id.clone();
            tokio::spawn(async move {
                if let Err(error) = kill(&connection, &query_id).await {
                    tracing::warn!(
                        target: "laravel_rust_clickhouse",
                        connection = connection.name(),
                        query_id = query_id.as_str(),
                        error = %error,
                        "a timed-out ClickHouse query couldn't be killed",
                    );
                }
            });
        }

        error
    }
}

/// The rows of a query, decoded one at a time as they arrive.
///
/// It's a [`Stream`] of `Result<T>`, and [`try_next`](Self::try_next) reads it without any
/// extension trait. Dropping it before the end closes the connection, which stops the query.
///
/// ```no_run
/// # #[derive(clickhouse::Row, serde::Deserialize)]
/// # struct Entry { amount: i64 }
/// # async fn example(connection: &laravel_rust_clickhouse::Connection) -> laravel_rust_clickhouse::Result<()> {
/// let mut entries = connection
///     .query("SELECT amount FROM entries WHERE tenant_id = {tenant:UInt64}")
///     .param("tenant", 42_u64)
///     .stream::<Entry>()?;
///
/// let mut total = 0;
/// while let Some(entry) = entries.try_next().await? {
///     total += entry.amount;
/// }
/// println!("{} rows, {total} total", entries.stats().rows);
/// # Ok(()) }
/// ```
#[must_use = "a stream does nothing until it's polled"]
pub struct RowStream<T> {
    /// `None` once the stream has ended, failed or been finished.
    cursor: Option<Pin<Box<RowCursor<T>>>>,
    run: Run,
    rows: u64,
    received_bytes: u64,
    decoded_bytes: u64,
    /// How long the read took, once it's over.
    elapsed: Option<Duration>,
    idle_timeout: Option<Duration>,
    idle: Option<Pin<Box<tokio::time::Sleep>>>,
    idle_armed: bool,
}

impl<T> RowStream<T> {
    /// The query's ID.
    #[must_use]
    pub fn query_id(&self) -> &str {
        &self.run.query_id
    }

    /// What the read has cost so far, or cost in all once the stream has ended.
    #[must_use]
    pub fn stats(&self) -> QueryStats {
        let (received_bytes, decoded_bytes) = self.bytes();

        QueryStats {
            query_id: self.run.query_id.clone(),
            elapsed: self.elapsed.unwrap_or_else(|| self.run.started.elapsed()),
            rows: self.rows,
            received_bytes,
            decoded_bytes,
        }
    }

    /// A handle that cancels the query from another task.
    #[must_use]
    pub fn cancel_handle(&self) -> CancelHandle {
        CancelHandle {
            connection: self.run.connection.clone(),
            query_id: self.run.query_id.clone(),
        }
    }

    /// Stops the query: closes the stream and asks the server to kill it.
    ///
    /// # Errors
    ///
    /// Fails when the `KILL QUERY` itself can't be run.
    pub async fn cancel(mut self) -> Result<()> {
        let handle = self.cancel_handle();
        self.finish(Some(QueryErrorKind::Cancelled.as_str().to_owned()));

        handle.cancel().await
    }

    fn bytes(&self) -> (u64, u64) {
        self.cursor
            .as_ref()
            .map_or((self.received_bytes, self.decoded_bytes), |cursor| {
                (cursor.received_bytes(), cursor.decoded_bytes())
            })
    }

    /// Ends the read: records what it cost, reports it, and drops the cursor.
    fn finish(&mut self, error: Option<String>) {
        (self.received_bytes, self.decoded_bytes) = self.bytes();
        self.cursor = None;
        self.idle = None;
        let elapsed = self
            .run
            .report(self.rows, self.received_bytes, self.decoded_bytes, error);
        self.elapsed.get_or_insert(elapsed);
    }

    fn fail(&mut self, error: ClientError) -> Error {
        let error = QueryError::from_client(error, self.run.connection.name(), &self.run.query_id)
            .after_rows(self.rows);
        self.finish(Some(error.error_type()));

        error.into()
    }

    fn time_out(&mut self) -> Error {
        (self.received_bytes, self.decoded_bytes) = self.bytes();
        self.cursor = None;
        self.idle = None;
        let error = self.run.timed_out(self.rows);
        self.elapsed
            .get_or_insert_with(|| self.run.started.elapsed());

        error.into()
    }
}

impl<T> RowStream<T>
where
    T: RowOwned + RowRead,
{
    /// The next row, `None` at the end of the result, or the error that ended the stream.
    ///
    /// # Errors
    ///
    /// Fails with [`Error::Query`] when the server reports an error, a row doesn't decode, the
    /// connection breaks, or the wait for a row passes the timeout. After an error the stream is
    /// over and returns `None`.
    pub async fn try_next(&mut self) -> Result<Option<T>> {
        poll_fn(|context| Pin::new(&mut *self).poll_next(context))
            .await
            .transpose()
    }
}

impl<T> Stream for RowStream<T>
where
    T: RowOwned + RowRead,
{
    type Item = Result<T>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(cursor) = this.cursor.as_mut() else {
            return Poll::Ready(None);
        };

        match Stream::poll_next(cursor.as_mut(), context) {
            Poll::Ready(Some(Ok(row))) => {
                this.rows += 1;
                this.idle_armed = false;
                Poll::Ready(Some(Ok(row)))
            }
            Poll::Ready(Some(Err(error))) => Poll::Ready(Some(Err(this.fail(error)))),
            Poll::Ready(None) => {
                this.finish(None);
                Poll::Ready(None)
            }
            Poll::Pending => {
                let Some(limit) = this.idle_timeout else {
                    return Poll::Pending;
                };
                // The timer is only touched when the cursor has nothing ready, so a fast stream
                // pays for it once per network read and not once per row.
                let deadline = tokio::time::Instant::now() + limit;
                let idle = this
                    .idle
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(deadline)));
                if !std::mem::replace(&mut this.idle_armed, true) {
                    idle.as_mut().reset(deadline);
                }

                match idle.as_mut().poll(context) {
                    Poll::Ready(()) => Poll::Ready(Some(Err(this.time_out()))),
                    Poll::Pending => Poll::Pending,
                }
            }
        }
    }
}

impl<T> Drop for RowStream<T> {
    fn drop(&mut self) {
        // A stream dropped early is a read the caller chose to stop, so it's reported as it
        // stands and not as a failure.
        if self.cursor.is_some() {
            self.finish(None);
        }
    }
}

impl<T> fmt::Debug for RowStream<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RowStream")
            .field("connection", &self.run.connection.name())
            .field("query_id", &self.run.query_id)
            .field("rows", &self.rows)
            .field("finished", &self.cursor.is_none())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parameter_names_and_query_ids_are_checked() {
        assert!(is_parameter_name("tenant_id"));
        assert!(is_parameter_name("_p0"));
        assert!(!is_parameter_name("0p"));
        assert!(!is_parameter_name("a b"));
        assert!(!is_parameter_name(""));

        assert!(is_query_id("9f1c2d3e-ledger.export:1"));
        assert!(!is_query_id(""));
        assert!(!is_query_id("it's"));
        assert!(!is_query_id(&"x".repeat(129)));
    }
}
