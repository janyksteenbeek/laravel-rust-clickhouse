//! Connections: the manager that names them, and the immutable handle a request works with.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, Weak};
use std::time::Duration;

use futures_util::future::BoxFuture;

use crate::builder::Select;
use crate::config::{
    Auth, ClickHouseConfig, Compression, ConnectionConfig, MigrationConfig, Secret,
    reserved_setting,
};
use crate::error::{Error, Result};
use crate::insert::{Insert, InsertBufferBuilder};
use crate::metrics::{Metrics, MetricsSnapshot, QueryObserver};
use crate::migrate::{Migrations, Migrator};
use crate::query::Query;
use crate::transport::{self, TransportKey};

/// What the manager and every handle it gave out share.
pub(crate) struct Shared {
    observer: RwLock<Option<Arc<dyn QueryObserver>>>,
    buffers: Mutex<Vec<Weak<dyn BufferControl>>>,
    closed: AtomicBool,
}

impl Shared {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            observer: RwLock::new(None),
            buffers: Mutex::new(Vec::new()),
            closed: AtomicBool::new(false),
        })
    }

    pub(crate) fn observer(&self) -> Option<Arc<dyn QueryObserver>> {
        self.observer
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Registers an insert buffer, so the manager can flush it on a tick and close it at
    /// shutdown. Fails once the manager is shut down.
    pub(crate) fn register(&self, buffer: Weak<dyn BufferControl>) -> Result<()> {
        let mut buffers = self.buffers.lock().unwrap_or_else(PoisonError::into_inner);
        if self.is_closed() {
            return Err(Error::Closed("manager"));
        }
        buffers.retain(|buffer| buffer.strong_count() > 0);
        buffers.push(buffer);

        Ok(())
    }

    fn open_buffers(&self) -> Vec<Arc<dyn BufferControl>> {
        let mut buffers = self.buffers.lock().unwrap_or_else(PoisonError::into_inner);
        buffers.retain(|buffer| buffer.strong_count() > 0);

        buffers.iter().filter_map(Weak::upgrade).collect()
    }
}

/// What the manager asks of an insert buffer, whatever its row type.
pub(crate) trait BufferControl: Send + Sync {
    /// Sends what's buffered now and waits for the answer.
    fn flush(self: Arc<Self>) -> BoxFuture<'static, Result<()>>;
    /// Sends what's buffered and refuses further rows.
    fn close(self: Arc<Self>) -> BoxFuture<'static, Result<()>>;
}

struct Registry {
    definitions: BTreeMap<String, ConnectionConfig>,
    connections: BTreeMap<String, Connection>,
    metrics: BTreeMap<String, Arc<Metrics>>,
    /// One HTTP pool per distinct way of opening sockets, shared by every connection that opens
    /// them that way.
    transports: HashMap<TransportKey, clickhouse::Client>,
}

/// The application's ClickHouse connections, by name.
///
/// Registration and lookup never open a socket: a connection is opened by the first statement
/// that needs one, and the sockets are pooled and reused. Resolve the manager with
/// `Inject<ClickHouseManager>` in a handler, or use the [`connection`](crate::connection) and
/// [`default_connection`](crate::default_connection) helpers.
///
/// Connections whose TLS and socket settings match share one HTTP pool, whatever their URLs,
/// users and databases are.
pub struct ClickHouseManager {
    default: String,
    migrations: MigrationConfig,
    registry: Mutex<Registry>,
    shared: Arc<Shared>,
}

impl ClickHouseManager {
    /// Builds a manager from configuration, without connecting.
    #[must_use]
    pub fn new(config: &ClickHouseConfig) -> Self {
        Self {
            default: config.default.clone(),
            migrations: config.migrations.clone(),
            registry: Mutex::new(Registry {
                definitions: config.connections.clone(),
                connections: BTreeMap::new(),
                metrics: BTreeMap::new(),
                transports: HashMap::new(),
            }),
            shared: Shared::new(),
        }
    }

    /// The default connection, named by [`ClickHouseConfig::default`], without opening it.
    ///
    /// # Errors
    ///
    /// Fails when the default connection isn't defined, or when its configuration is invalid.
    pub fn default_connection(&self) -> Result<Connection> {
        self.connection(&self.default)
    }

    /// A connection by name, without opening it. Every lookup of a name returns a handle to the
    /// same connection.
    ///
    /// # Errors
    ///
    /// Fails when the name isn't defined, or when its configuration is invalid, as
    /// [`ConnectionConfig::validate`] describes.
    pub fn connection(&self, name: &str) -> Result<Connection> {
        let mut registry = self.lock();
        if let Some(connection) = registry.connections.get(name) {
            return Ok(connection.clone());
        }

        let config = registry
            .definitions
            .get(name)
            .ok_or_else(|| Error::UnknownConnection(name.to_owned()))?
            .clone();
        config.validate(name)?;

        let key = TransportKey::of(&config);
        let base = match registry.transports.get(&key) {
            Some(base) => base.clone(),
            None => {
                let base = key.build()?;
                registry.transports.insert(key, base.clone());
                base
            }
        };
        let metrics = Arc::clone(registry.metrics.entry(name.to_owned()).or_default());
        let connection = Connection::build(
            name,
            config,
            base,
            metrics,
            Arc::clone(&self.shared),
            &self.migrations,
        );
        registry
            .connections
            .insert(name.to_owned(), connection.clone());

        Ok(connection)
    }

    /// Adds a connection, or replaces the one with the same name, for future lookups. Handles to
    /// a replaced connection keep working with the configuration they were built from.
    pub fn add_connection(&self, name: impl Into<String>, config: ConnectionConfig) {
        let name = name.into();
        let mut registry = self.lock();
        registry.connections.remove(&name);
        registry.definitions.insert(name, config);
    }

    /// Unregisters a connection, so later lookups of `name` fail. Existing handles keep working.
    pub fn remove_connection(&self, name: &str) {
        let mut registry = self.lock();
        registry.definitions.remove(name);
        registry.connections.remove(name);
    }

    /// The names of the defined connections.
    #[must_use]
    pub fn connection_names(&self) -> Vec<String> {
        self.lock().definitions.keys().cloned().collect()
    }

    /// The name of the default connection.
    #[must_use]
    pub fn default_name(&self) -> &str {
        &self.default
    }

    /// Sends every finished operation to `observer`, replacing any earlier observer.
    pub fn observe(&self, observer: impl QueryObserver) {
        *self
            .shared
            .observer
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(observer));
    }

    /// Each used connection's totals, by name.
    #[must_use]
    pub fn metrics(&self) -> BTreeMap<String, MetricsSnapshot> {
        self.lock()
            .metrics
            .iter()
            .map(|(name, metrics)| (name.clone(), metrics.snapshot()))
            .collect()
    }

    /// Flushes every open insert buffer now, and waits for the flushes.
    ///
    /// # Errors
    ///
    /// Every buffer is flushed even when one fails; the first failure is returned. Each failed
    /// buffer also keeps its own error, which its next `write`, `flush` or `close` returns.
    pub async fn flush(&self) -> Result<()> {
        let mut first_error = None;
        for buffer in self.shared.open_buffers() {
            if let Err(error) = buffer.flush().await {
                first_error.get_or_insert(error);
            }
        }

        first_error.map_or(Ok(()), Err)
    }

    /// Shuts the manager down gracefully: every open insert buffer sends what it holds and then
    /// refuses further rows, and no new buffer can be started.
    ///
    /// Queries and one-shot inserts keep working, so requests still in flight can finish.
    ///
    /// # Errors
    ///
    /// Every buffer is closed even when one fails; the first failure is returned.
    pub async fn shutdown(&self) -> Result<()> {
        self.shared.closed.store(true, Ordering::Release);

        let mut first_error = None;
        for buffer in self.shared.open_buffers() {
            if let Err(error) = buffer.close().await {
                first_error.get_or_insert(error);
            }
        }

        first_error.map_or(Ok(()), Err)
    }

    /// Whether [`shutdown`](Self::shutdown) has been called.
    #[must_use]
    pub fn is_shut_down(&self) -> bool {
        self.shared.is_closed()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl fmt::Debug for ClickHouseManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickHouseManager")
            .field("default", &self.default)
            .field("connections", &self.connection_names())
            .finish_non_exhaustive()
    }
}

pub(crate) struct Inner {
    pub(crate) name: Arc<str>,
    pub(crate) database: Arc<str>,
    /// The configuration this handle was built from. It's never changed: a derived handle gets a
    /// copy of its own.
    config: ConnectionConfig,
    /// The official client on the shared pool, before any URL, user or database.
    base: clickhouse::Client,
    /// The official client with this handle's URL, user, database and settings.
    pub(crate) client: clickhouse::Client,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) shared: Arc<Shared>,
    pub(crate) migrations: MigrationConfig,
}

/// A handle to one connection, bound to a database, a user and a set of settings.
///
/// A handle is immutable. The methods that change the database, the user or a setting return a
/// **new** handle and leave this one as it was, so a handle given to one request can never start
/// reading another tenant's database because a second request changed something. There is no
/// "current database" to switch, and no state travels through task-locals. Every handle derived
/// from a connection shares its HTTP pool, so deriving one per request opens no sockets.
///
/// ```no_run
/// # async fn example(manager: &laravel_rust_clickhouse::ClickHouseManager) -> laravel_rust_clickhouse::Result<()> {
/// let shared = manager.connection("default")?;
///
/// // Each request derives a handle for its tenant. `shared` is unchanged.
/// let acme = shared.with_database("tenant_acme");
/// let globex = shared.with_database("tenant_globex");
///
/// let entries: u64 = acme.query("SELECT count() FROM entries").scalar().await?;
/// # let _ = (entries, globex);
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Connection {
    pub(crate) inner: Arc<Inner>,
}

impl Connection {
    fn build(
        name: &str,
        config: ConnectionConfig,
        base: clickhouse::Client,
        metrics: Arc<Metrics>,
        shared: Arc<Shared>,
        migrations: &MigrationConfig,
    ) -> Self {
        let client = configure(&base, &config);

        Self {
            inner: Arc::new(Inner {
                name: name.into(),
                database: config.database.as_str().into(),
                config,
                base,
                client,
                metrics,
                shared,
                migrations: migrations.clone(),
            }),
        }
    }

    /// A new handle from a changed copy of this handle's configuration, on the same pool.
    fn derive(&self, change: impl FnOnce(&mut ConnectionConfig)) -> Self {
        let mut config = self.inner.config.clone();
        change(&mut config);

        Self::build(
            &self.inner.name,
            config,
            self.inner.base.clone(),
            Arc::clone(&self.inner.metrics),
            Arc::clone(&self.inner.shared),
            &self.inner.migrations,
        )
    }

    /// A new handle bound to another database, with the same user and settings.
    #[must_use]
    pub fn with_database(&self, database: impl Into<String>) -> Self {
        let database = database.into();
        self.derive(|config| config.database = database)
    }

    /// A new handle that authenticates as another user, to the same database.
    #[must_use]
    pub fn with_credentials(
        &self,
        username: impl Into<String>,
        password: impl Into<Secret>,
    ) -> Self {
        let auth = Auth::Credentials {
            username: username.into(),
            password: password.into(),
        };
        self.derive(|config| config.auth = auth)
    }

    /// A new handle that authenticates with a JWT access token.
    #[must_use]
    pub fn with_access_token(&self, token: impl Into<Secret>) -> Self {
        let auth = Auth::AccessToken(token.into());
        self.derive(|config| config.auth = auth)
    }

    /// A new handle that activates these roles for every statement. An empty list means the
    /// user's default roles.
    #[must_use]
    pub fn with_roles(&self, roles: impl IntoIterator<Item = impl Into<String>>) -> Self {
        let roles: Vec<String> = roles.into_iter().map(Into::into).collect();
        self.derive(|config| config.roles = roles)
    }

    /// A new handle that sends one more ClickHouse setting with every statement.
    ///
    /// # Errors
    ///
    /// Fails for a name that isn't a setting, or that the connection or the query sets itself,
    /// such as `query_id` or a `param_*`.
    pub fn with_setting(&self, name: impl Into<String>, value: impl Into<String>) -> Result<Self> {
        let (name, value) = (name.into(), value.into());
        reserved_setting(&name).map_err(Error::Statement)?;

        Ok(self.derive(|config| {
            config.settings.insert(name, value);
        }))
    }

    /// A new handle that compresses bodies differently.
    ///
    /// The server compresses a response in blocks, so with compression on, the rows of a slow
    /// trickle arrive in bursts. Turn compression off for a stream that must deliver each row as
    /// soon as the server has it.
    #[must_use]
    pub fn with_compression(&self, compression: Compression) -> Self {
        self.derive(|config| config.compression = compression)
    }

    /// A new handle whose reads and commands may take this long, or without a limit for `None`.
    #[must_use]
    pub fn with_query_timeout(&self, timeout: Option<Duration>) -> Self {
        self.derive(|config| config.query_timeout = timeout)
    }

    /// A new handle whose inserts may take this long to send a chunk and to be acknowledged, or
    /// without a limit for `None`.
    #[must_use]
    pub fn with_insert_timeout(&self, timeout: Option<Duration>) -> Self {
        self.derive(|config| config.insert_timeout = timeout)
    }

    /// The name the connection is configured under.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// The database this handle is bound to.
    #[must_use]
    pub fn database(&self) -> &str {
        &self.inner.database
    }

    /// The configuration this handle was built from. Its `Debug` output redacts credentials.
    #[must_use]
    pub fn config(&self) -> &ConnectionConfig {
        &self.inner.config
    }

    /// The official client, configured as this handle is, for anything this crate doesn't wrap.
    ///
    /// Statements run through it skip this crate's timeouts, query IDs and metrics.
    #[must_use]
    pub fn client(&self) -> &clickhouse::Client {
        &self.inner.client
    }

    /// Forgets the table schemas this handle has read for validating inserts. Call it after a
    /// table this handle inserts into has changed, so the next insert reads its columns again.
    ///
    /// A handle reads a table's columns once, before its first insert into it. Handles derived
    /// with a different database, user or setting keep schemas of their own.
    pub async fn forget_schemas(&self) {
        self.inner.client.clear_cached_metadata().await;
    }

    /// Starts a parameterized statement.
    ///
    /// Write each value as a `{name:Type}` placeholder and bind it with
    /// [`param`](Query::param). The server substitutes the values, so they're never spliced into
    /// the SQL text, and a `?` in the text is just a question mark.
    ///
    /// ```no_run
    /// # async fn example(connection: &laravel_rust_clickhouse::Connection) -> laravel_rust_clickhouse::Result<()> {
    /// let total: u64 = connection
    ///     .query("SELECT count() FROM entries WHERE tenant_id = {tenant:UInt64}")
    ///     .param("tenant", 42_u64)
    ///     .scalar()
    ///     .await?;
    /// # let _ = total;
    /// # Ok(()) }
    /// ```
    pub fn query(&self, sql: &str) -> Query {
        Query::new(self.clone(), sql)
    }

    /// Runs a statement that returns nothing, such as DDL.
    ///
    /// # Errors
    ///
    /// Fails as [`Query::execute`] does.
    pub async fn execute(&self, sql: &str) -> Result<()> {
        self.query(sql).execute().await
    }

    /// Starts a fluent `SELECT` from a table, such as `entries` or `ledger.entries`.
    pub fn table(&self, table: &str) -> Select {
        Select::new(self.clone(), table)
    }

    /// Starts one `INSERT` of typed rows into a table.
    pub fn insert<T>(&self, table: &str) -> Insert<T> {
        Insert::new(self.clone(), table)
    }

    /// Starts configuring an insert buffer for a table: rows are collected and sent in batches
    /// bounded by rows, bytes and time.
    pub fn insert_buffer<T>(&self, table: &str) -> InsertBufferBuilder<T> {
        InsertBufferBuilder::new(self.clone(), table)
    }

    /// A migrator that applies `migrations` through this handle, to its database.
    pub fn migrator(&self, migrations: Migrations) -> Migrator {
        Migrator::new(self.clone(), migrations)
    }

    /// Checks that the server answers and accepts the credentials.
    ///
    /// # Errors
    ///
    /// Fails when the server can't be reached or rejects the user.
    pub async fn ping(&self) -> Result<()> {
        self.query("SELECT 1").scalar::<u8>().await.map(|_| ())
    }

    /// The server's version, such as `26.8.55.16`.
    ///
    /// # Errors
    ///
    /// Fails when the server can't be reached or rejects the user.
    pub async fn server_version(&self) -> Result<String> {
        self.query("SELECT version()").scalar().await
    }

    /// This connection's totals since the application started. Handles derived from one named
    /// connection share them.
    #[must_use]
    pub fn metrics(&self) -> MetricsSnapshot {
        self.inner.metrics.snapshot()
    }
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let user = match &self.inner.config.auth {
            Auth::Credentials { username, .. } => username.as_str(),
            Auth::AccessToken(_) => "[access token]",
        };

        f.debug_struct("Connection")
            .field("name", &self.inner.name)
            .field("url", &self.inner.config.origin())
            .field("database", &self.inner.database)
            .field("user", &user)
            .finish_non_exhaustive()
    }
}

/// The official client for one handle: the shared pool, plus the handle's own configuration.
fn configure(base: &clickhouse::Client, config: &ConnectionConfig) -> clickhouse::Client {
    let mut client = base
        .clone()
        .with_url(&config.url)
        .with_database(&config.database)
        .with_compression(transport::compression(config.compression))
        .with_validation(config.validation);

    client = match &config.auth {
        Auth::Credentials { username, password } => {
            client.with_user(username).with_password(password.expose())
        }
        Auth::AccessToken(token) => client.with_access_token(token.expose()),
    };
    if !config.roles.is_empty() {
        client = client.with_roles(&config.roles);
    }
    for (name, value) in &config.settings {
        client = client.with_setting(name, value);
    }

    client
}
