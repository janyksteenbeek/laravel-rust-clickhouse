//! Errors, and what each one says about the state of the server.

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;

use clickhouse::error::Error as ClientError;

/// A result with this crate's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything that can go wrong in this crate.
///
/// The messages name connections, tables and query IDs. They never include bound parameter
/// values or credentials. A server's own exception text is passed through as the error's source,
/// because it's the server's account of what failed.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The configuration can't be used, such as a URL that doesn't parse or a CA file that can't
    /// be read.
    #[error("ClickHouse configuration error: {0}")]
    Config(String),

    /// A connection name that isn't in the configuration.
    #[error("the ClickHouse connection `{0}` isn't defined")]
    UnknownConnection(String),

    /// A statement was built wrongly, such as an empty identifier or an unsafe type name.
    #[error("invalid ClickHouse statement: {0}")]
    Statement(String),

    /// A read or a command failed.
    #[error(transparent)]
    Query(Box<QueryError>),

    /// An insert failed. [`WriteError::outcome`] says whether the rows may have been committed.
    #[error(transparent)]
    Write(Box<WriteError>),

    /// A migration failed.
    #[error(transparent)]
    Migration(Box<MigrationError>),

    /// The insert buffer or the manager has been closed, so it accepts no more work.
    #[error("the ClickHouse {0} is closed")]
    Closed(&'static str),
}

impl Error {
    pub(crate) fn config(message: impl Into<String>) -> Self {
        Self::Config(message.into())
    }

    pub(crate) fn statement(message: impl Into<String>) -> Self {
        Self::Statement(message.into())
    }

    /// The failed query, when the error is a [`QueryError`].
    #[must_use]
    pub fn as_query(&self) -> Option<&QueryError> {
        match self {
            Self::Query(error) => Some(error),
            _ => None,
        }
    }

    /// The failed insert, when the error is a [`WriteError`].
    #[must_use]
    pub fn as_write(&self) -> Option<&WriteError> {
        match self {
            Self::Write(error) => Some(error),
            _ => None,
        }
    }

    /// The failed migration, when the error is a [`MigrationError`].
    #[must_use]
    pub fn as_migration(&self) -> Option<&MigrationError> {
        match self {
            Self::Migration(error) => Some(error),
            _ => None,
        }
    }
}

// The detailed errors are boxed, so a `Result` stays small on the paths that never fail.
impl From<QueryError> for Error {
    fn from(error: QueryError) -> Self {
        Self::Query(Box::new(error))
    }
}

impl From<WriteError> for Error {
    fn from(error: WriteError) -> Self {
        Self::Write(Box::new(error))
    }
}

impl From<MigrationError> for Error {
    fn from(error: MigrationError) -> Self {
        Self::Migration(Box::new(error))
    }
}

/// Why a read or a command failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum QueryErrorKind {
    /// The query ran longer than its timeout, on the client or on the server.
    Timeout,
    /// The query was cancelled, by [`CancelHandle::cancel`](crate::CancelHandle::cancel) or by
    /// someone else's `KILL QUERY`.
    Cancelled,
    /// The server rejected the query or failed while running it.
    Server,
    /// The connection failed: it couldn't be opened, or it broke.
    Network,
    /// The response couldn't be decoded into the row type, or the row type doesn't match the
    /// columns.
    Decode,
    /// A parameter or a setting was invalid before the query was sent.
    InvalidParams,
    /// The query returned no rows where one was required.
    RowNotFound,
    /// Anything else.
    Other,
}

impl QueryErrorKind {
    /// A short, stable label, for `error.type` in telemetry.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
            Self::Server => "server",
            Self::Network => "network",
            Self::Decode => "decode",
            Self::InvalidParams => "invalid_params",
            Self::RowNotFound => "row_not_found",
            Self::Other => "other",
        }
    }
}

/// A failed read or command.
#[derive(Debug, Clone)]
pub struct QueryError {
    /// Why it failed.
    pub kind: QueryErrorKind,
    /// The ClickHouse exception code, such as `60` for `UNKNOWN_TABLE`, when the server sent one.
    pub code: Option<u32>,
    /// The name of the connection the query ran on.
    pub connection: String,
    /// The query's ID, as `system.query_log` records it.
    pub query_id: String,
    /// How many rows the stream had already yielded when it failed. A value above zero means
    /// the consumer has acted on a result that is incomplete.
    pub rows_yielded: u64,
    source: Option<Arc<dyn StdError + Send + Sync>>,
}

impl QueryError {
    pub(crate) fn new(kind: QueryErrorKind, connection: &str, query_id: &str) -> Self {
        Self {
            kind,
            code: None,
            connection: connection.to_owned(),
            query_id: query_id.to_owned(),
            rows_yielded: 0,
            source: None,
        }
    }

    pub(crate) fn from_client(error: ClientError, connection: &str, query_id: &str) -> Self {
        let (kind, code) = classify(&error);

        Self {
            kind,
            code,
            connection: connection.to_owned(),
            query_id: query_id.to_owned(),
            rows_yielded: 0,
            source: Some(Arc::new(error)),
        }
    }

    pub(crate) const fn after_rows(mut self, rows: u64) -> Self {
        self.rows_yielded = rows;
        self
    }

    /// Whether the stream had already yielded rows when it failed.
    #[must_use]
    pub const fn is_partial(&self) -> bool {
        self.rows_yielded > 0
    }

    /// A label for `error.type`: the server's exception code when there is one, otherwise the
    /// kind.
    #[must_use]
    pub fn error_type(&self) -> String {
        self.code
            .map_or_else(|| self.kind.as_str().to_owned(), |code| code.to_string())
    }
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let what = match self.kind {
            QueryErrorKind::Timeout => "timed out",
            QueryErrorKind::Cancelled => "was cancelled",
            QueryErrorKind::RowNotFound => "returned no rows",
            _ => "failed",
        };
        write!(
            f,
            "ClickHouse query `{}` on connection `{}` {what}",
            self.query_id, self.connection
        )?;
        if self.rows_yielded > 0 {
            write!(f, " after yielding {} rows", self.rows_yielded)?;
        }
        if let Some(source) = &self.source {
            write!(f, ": {source}")?;
        }
        Ok(())
    }
}

impl StdError for QueryError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source.as_deref().map(|source| source as _)
    }
}

/// What is known about the rows of a failed insert.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WriteOutcome {
    /// **Known failure.** The insert never reached the server: the connection couldn't be opened,
    /// or preparing the insert failed before any row was sent. Nothing was committed.
    NotSent,
    /// **Known failure.** The server refused the insert with an error of its own, such as an
    /// unknown table, a type mismatch or a violated constraint, or the client's row encoder
    /// refused a row and aborted the request. Sending the same rows again fails the same way.
    ///
    /// ClickHouse commits an insert one block, and one partition, at a time. A batch that fits
    /// one insert block (about a million rows by default) and one partition is rejected whole;
    /// a batch that spans several may leave behind the ones the server finished first.
    Rejected,
    /// **Unknown commit outcome.** The rows were sent and their fate wasn't reported: the
    /// connection broke, the wait for the server's answer timed out, or the server stopped the
    /// insert part-way because it was cancelled or ran past its time limit. The rows may or may
    /// not be stored. Sending them again duplicates them unless the insert is idempotent.
    Unknown,
}

impl WriteOutcome {
    /// A short, stable label, for telemetry.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotSent => "not_sent",
            Self::Rejected => "rejected",
            Self::Unknown => "unknown",
        }
    }
}

/// A failed insert.
#[derive(Debug, Clone)]
pub struct WriteError {
    /// Whether the rows may have been committed.
    pub outcome: WriteOutcome,
    /// The ClickHouse exception code, when the server sent one.
    pub code: Option<u32>,
    /// The name of the connection the insert ran on.
    pub connection: String,
    /// The table the rows were for.
    pub table: String,
    /// The query ID of the last attempt.
    pub query_id: String,
    /// The number of rows in the batch.
    pub rows: u64,
    /// The size of the batch, as uncompressed RowBinary.
    pub bytes: u64,
    /// How many times the batch was sent.
    pub attempts: u32,
    /// The deduplication token every attempt carried, when the insert used one.
    pub deduplication_token: Option<String>,
    source: Option<Arc<dyn StdError + Send + Sync>>,
}

impl WriteError {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        outcome: WriteOutcome,
        error: ClientError,
        connection: &str,
        table: &str,
        query_id: &str,
        rows: u64,
        bytes: u64,
        attempts: u32,
        deduplication_token: Option<String>,
    ) -> Self {
        let (_, code) = classify(&error);

        Self {
            outcome,
            code,
            connection: connection.to_owned(),
            table: table.to_owned(),
            query_id: query_id.to_owned(),
            rows,
            bytes,
            attempts,
            deduplication_token,
            source: Some(Arc::new(error)),
        }
    }

    /// Whether the failure is known: nothing was committed, as far as the server reported.
    #[must_use]
    pub const fn is_known_failure(&self) -> bool {
        matches!(self.outcome, WriteOutcome::NotSent | WriteOutcome::Rejected)
    }

    /// Whether the rows may have been committed even though the insert failed.
    #[must_use]
    pub const fn is_unknown_outcome(&self) -> bool {
        matches!(self.outcome, WriteOutcome::Unknown)
    }
}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let what = match self.outcome {
            WriteOutcome::NotSent => "wasn't sent (known failure)",
            WriteOutcome::Rejected => "was rejected (known failure)",
            WriteOutcome::Unknown => {
                "has an unknown commit outcome: the rows may or may not be stored"
            }
        };
        write!(
            f,
            "ClickHouse insert `{}` of {} rows into `{}` on connection `{}` {what}",
            self.query_id, self.rows, self.table, self.connection
        )?;
        if self.attempts > 1 {
            write!(f, " after {} attempts", self.attempts)?;
        }
        if let Some(source) = &self.source {
            write!(f, ": {source}")?;
        }
        Ok(())
    }
}

impl StdError for WriteError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source.as_deref().map(|source| source as _)
    }
}

/// A failed migration run.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum MigrationError {
    /// Two migrations share a name.
    #[error("two ClickHouse migrations are named `{0}`: give each a name of its own")]
    Duplicate(String),

    /// A migration has no statements.
    #[error("the ClickHouse migration `{0}` is empty")]
    Empty(String),

    /// A migration that has already run was edited afterwards.
    #[error(
        "the ClickHouse migration `{migration}` changed after it ran: its checksum is {found}, and {recorded} was \
         recorded. Migrations are forward-only, so put the change in a new migration"
    )]
    Modified {
        /// The migration's name.
        migration: String,
        /// The checksum recorded when it ran.
        recorded: String,
        /// The checksum of the migration as it is now.
        found: String,
    },

    /// A statement of a migration failed. The statements before it stay applied, and the
    /// migration isn't recorded, so the next run starts it from its first statement.
    #[error(
        "the ClickHouse migration `{migration}` failed at statement {statement} of {statements}: {source}"
    )]
    Statement {
        /// The migration's name.
        migration: String,
        /// The failing statement's position, from 1.
        statement: usize,
        /// How many statements the migration has.
        statements: usize,
        /// Why it failed.
        #[source]
        source: Box<QueryError>,
    },

    /// The table that records migrations couldn't be read or written.
    #[error("the ClickHouse migrations table `{table}` couldn't be {action}: {source}")]
    Repository {
        /// The table's name.
        table: String,
        /// What was being done: `created`, `read` or `written`.
        action: &'static str,
        /// Why it failed.
        #[source]
        source: Box<Error>,
    },
}

/// The kind and exception code of a client error.
pub(crate) fn classify(error: &ClientError) -> (QueryErrorKind, Option<u32>) {
    match error {
        ClientError::BadResponse(message) => {
            let code = exception_code(message);
            let kind = match code {
                // TIMEOUT_EXCEEDED, TOO_SLOW
                Some(159 | 160) => QueryErrorKind::Timeout,
                // QUERY_WAS_CANCELLED, QUERY_WAS_CANCELLED_BY_CLIENT
                Some(394 | 735) => QueryErrorKind::Cancelled,
                _ => QueryErrorKind::Server,
            };
            (kind, code)
        }
        ClientError::TimedOut => (QueryErrorKind::Timeout, None),
        ClientError::Network(_) => (QueryErrorKind::Network, None),
        ClientError::RowNotFound => (QueryErrorKind::RowNotFound, None),
        ClientError::InvalidParams(_) => (QueryErrorKind::InvalidParams, None),
        ClientError::DataFormat(_)
        | ClientError::Decompression(_)
        | ClientError::Compression(_)
        | ClientError::NotEnoughData
        | ClientError::InvalidUtf8Encoding(_)
        | ClientError::InvalidTagEncoding(_)
        | ClientError::VariantDiscriminatorIsOutOfBound(_)
        | ClientError::SequenceMustHaveLength
        | ClientError::DeserializeAnyNotSupported
        | ClientError::InvalidColumnsHeader(_)
        | ClientError::SchemaMismatch(_)
        | ClientError::Custom(_) => (QueryErrorKind::Decode, None),
        _ => (QueryErrorKind::Other, None),
    }
}

/// The code of a server exception, from text such as `Code: 60. DB::Exception: ...`.
///
/// When the server sends only the `X-ClickHouse-Exception-Code` header's value, the message is
/// the bare number.
fn exception_code(message: &str) -> Option<u32> {
    let message = message.trim_start();
    if let Ok(code) = message.trim().parse() {
        return Some(code);
    }

    let rest = &message[message.find("Code: ")? + "Code: ".len()..];
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();

    rest[..digits].parse().ok()
}

/// Whether the connection was never opened, so nothing can have been sent.
pub(crate) fn never_connected(error: &ClientError) -> bool {
    let ClientError::Network(source) = error else {
        return false;
    };

    source
        .downcast_ref::<hyper_util::client::legacy::Error>()
        .is_some_and(hyper_util::client::legacy::Error::is_connect)
}

/// What a failure while rows were being sent, or while waiting for the answer, says about them.
pub(crate) fn write_outcome(error: &ClientError) -> WriteOutcome {
    if never_connected(error) {
        return WriteOutcome::NotSent;
    }

    match classify(error).0 {
        // The server refused the rows, or the encoder refused one before the request completed.
        QueryErrorKind::Server | QueryErrorKind::Decode | QueryErrorKind::InvalidParams => {
            WriteOutcome::Rejected
        }
        // Silence, and also an insert the server stopped while it ran: a kill or a time limit
        // interrupts it wherever it is, which says nothing about what it had already written.
        _ => WriteOutcome::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exception_codes_are_read_from_server_messages() {
        assert_eq!(
            exception_code(
                "Code: 60. DB::Exception: Unknown table expression identifier 'x'. (UNKNOWN_TABLE)"
            ),
            Some(60)
        );
        assert_eq!(
            exception_code("  Code: 159. DB::Exception: Timeout exceeded"),
            Some(159)
        );
        assert_eq!(exception_code("516"), Some(516));
        assert_eq!(exception_code("Internal Server Error"), None);
        assert_eq!(exception_code("Code: . nothing"), None);
    }

    #[test]
    fn server_errors_are_classified_by_code() {
        let timeout = ClientError::BadResponse("Code: 159. DB::Exception: Timeout exceeded".into());
        assert_eq!(classify(&timeout), (QueryErrorKind::Timeout, Some(159)));

        let cancelled =
            ClientError::BadResponse("Code: 394. DB::Exception: Query was cancelled".into());
        assert_eq!(classify(&cancelled), (QueryErrorKind::Cancelled, Some(394)));

        let unknown_table =
            ClientError::BadResponse("Code: 60. DB::Exception: Unknown table".into());
        assert_eq!(classify(&unknown_table), (QueryErrorKind::Server, Some(60)));
    }

    #[test]
    fn a_server_answer_is_a_known_failure_and_silence_is_not() {
        let rejected =
            ClientError::BadResponse("Code: 469. DB::Exception: Constraint violated".into());
        assert_eq!(write_outcome(&rejected), WriteOutcome::Rejected);

        assert_eq!(write_outcome(&ClientError::TimedOut), WriteOutcome::Unknown);

        let broken = ClientError::Network("connection reset by peer".into());
        assert_eq!(write_outcome(&broken), WriteOutcome::Unknown);

        let refused = ClientError::Custom("a row the encoder refused".into());
        assert_eq!(write_outcome(&refused), WriteOutcome::Rejected);

        // An insert the server stopped part-way says nothing about what it had written.
        let killed =
            ClientError::BadResponse("Code: 394. DB::Exception: Query was cancelled".into());
        assert_eq!(write_outcome(&killed), WriteOutcome::Unknown);
        let timed_out =
            ClientError::BadResponse("Code: 159. DB::Exception: Timeout exceeded".into());
        assert_eq!(write_outcome(&timed_out), WriteOutcome::Unknown);
    }

    #[test]
    fn messages_name_the_query_but_never_a_value() {
        let error = QueryError::new(QueryErrorKind::Timeout, "analytics", "q-1").after_rows(3);

        assert_eq!(
            error.to_string(),
            "ClickHouse query `q-1` on connection `analytics` timed out after yielding 3 rows"
        );
        assert!(error.is_partial());
    }
}
