//! The `ClickHouseConfig` section: the named connections and how each one connects.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use laravel::config::Env;
use url::Url;

use crate::error::{Error, Result};

/// A value that must never be printed: a password or an access token.
///
/// Its `Debug` output is `[redacted]`, and it has no `Display`. Read it with
/// [`expose`](Self::expose) only where it's sent to the server.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    /// Wraps a secret value.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The secret itself.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// Whether the secret is the empty string.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

impl FromStr for Secret {
    type Err = std::convert::Infallible;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Ok(Self::new(value))
    }
}

impl From<&str> for Secret {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl From<String> for Secret {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

/// How a connection proves who it is.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Auth {
    /// A ClickHouse user and password.
    Credentials {
        /// The user's name.
        username: String,
        /// The user's password.
        password: Secret,
    },
    /// A JWT access token, which ClickHouse Cloud accepts.
    AccessToken(Secret),
}

impl Default for Auth {
    fn default() -> Self {
        Self::Credentials {
            username: "default".into(),
            password: Secret::default(),
        }
    }
}

/// How request and response bodies are compressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum Compression {
    /// No compression.
    None,
    /// LZ4, which costs little CPU. It needs the `lz4` feature, which is on by default.
    Lz4,
    /// Zstandard at the given level, which compresses better and costs more CPU. It needs the
    /// `zstd` feature.
    Zstd(u8),
    /// Whatever the build supports: LZ4 when the `lz4` feature is on, otherwise none.
    #[default]
    Auto,
}

impl FromStr for Compression {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "none" | "off" => Ok(Self::None),
            "lz4" => Ok(Self::Lz4),
            "zstd" => Ok(Self::Zstd(3)),
            "auto" => Ok(Self::Auto),
            other => Err(format!("`{other}` isn't `none`, `lz4`, `zstd` or `auto`")),
        }
    }
}

/// Which certificate authorities a TLS connection trusts.
///
/// A server's certificate is always verified, and so is its host name. There is no setting that
/// turns verification off: a server with a private or self-signed certificate is trusted by
/// naming its CA in [`Tls::ca_file`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum TlsRoots {
    /// The Mozilla root certificates bundled in the binary.
    #[default]
    WebPki,
    /// The operating system's trust store. It needs the `native-roots` feature.
    Native,
}

impl FromStr for TlsRoots {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "webpki" | "bundled" => Ok(Self::WebPki),
            "native" | "system" => Ok(Self::Native),
            other => Err(format!("`{other}` isn't `webpki` or `native`")),
        }
    }
}

/// How an `https://` connection verifies the server.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct Tls {
    /// The root certificates to trust.
    pub roots: TlsRoots,
    /// A PEM file of extra certificate authorities to trust, such as a private CA. When it's set,
    /// the connection trusts these in addition to [`roots`](Self::roots).
    pub ca_file: Option<PathBuf>,
}

/// One named connection: where it connects, as whom, and its limits.
///
/// The `Debug` output shows the URL's origin only, and redacts the password, the access token and
/// the values of the settings.
///
/// ```
/// use std::time::Duration;
/// use laravel_rust_clickhouse::{Compression, ConnectionConfig};
///
/// let connection = ConnectionConfig::new("https://analytics.internal:8443")
///     .database("ledger")
///     .credentials("ledger_app", "s3cret")
///     .compression(Compression::Lz4)
///     .query_timeout(Duration::from_secs(10))
///     .setting("max_threads", "4");
///
/// assert!(!format!("{connection:?}").contains("s3cret"));
/// ```
#[derive(Clone)]
pub struct ConnectionConfig {
    /// The server's HTTP endpoint, such as `https://analytics.internal:8443`. A user, password
    /// or database given in the URL to [`new`](Self::new) is moved into the matching field.
    pub url: String,
    /// The database that unqualified table names refer to.
    pub database: String,
    /// Who the connection authenticates as.
    pub auth: Auth,
    /// The roles to activate for every statement. Empty means the user's default roles.
    pub roles: Vec<String>,
    /// How bodies are compressed.
    pub compression: Compression,
    /// How TLS verifies the server.
    pub tls: Tls,
    /// How long opening a TCP connection may take.
    pub connect_timeout: Duration,
    /// How long a read or a command may take, or `None` for no limit. For a stream it limits the
    /// wait for each row.
    pub query_timeout: Option<Duration>,
    /// How long sending a chunk of an insert may take, and how long the server may take to
    /// acknowledge the insert, or `None` for no limit.
    pub insert_timeout: Option<Duration>,
    /// Whether a query's timeout is also sent to the server as `max_execution_time`, so the server
    /// stops the work too. Turn it off for users in `readonly` mode, which may not change
    /// settings.
    pub server_side_timeout: bool,
    /// Whether a query that times out on the client is also killed on the server.
    pub kill_on_timeout: bool,
    /// How long an idle pooled connection is kept. Keep it below the server's
    /// `keep_alive_timeout`.
    pub pool_idle_timeout: Duration,
    /// How many idle connections the pool keeps for the server.
    pub pool_max_idle: usize,
    /// ClickHouse settings sent with every statement.
    pub settings: BTreeMap<String, String>,
    /// Whether row types are checked against the table's or the result's columns. Checking costs
    /// some throughput and turns a mismatch into a clear error instead of corrupt data.
    pub validation: bool,
}

impl ConnectionConfig {
    /// A connection to the server at `url`, as the `default` user, to the `default` database.
    ///
    /// The URL may carry a user, a password and a database, as in
    /// `https://app:secret@analytics.internal:8443/ledger`. They're moved out of the URL, so the
    /// URL this config keeps and prints holds no credentials.
    pub fn new(url: impl Into<String>) -> Self {
        let mut config = Self {
            url: url.into(),
            database: "default".into(),
            auth: Auth::default(),
            roles: Vec::new(),
            compression: Compression::default(),
            tls: Tls::default(),
            connect_timeout: Duration::from_secs(5),
            query_timeout: Some(Duration::from_secs(30)),
            insert_timeout: Some(Duration::from_secs(30)),
            server_side_timeout: true,
            kill_on_timeout: true,
            pool_idle_timeout: Duration::from_secs(2),
            pool_max_idle: 16,
            settings: BTreeMap::new(),
            validation: true,
        };
        config.take_url_parts();

        config
    }

    /// Moves a user, a password and a database out of the URL, leaving its origin.
    fn take_url_parts(&mut self) {
        let Ok(mut url) = Url::parse(&self.url) else {
            return;
        };
        if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
            return;
        }

        let username = percent_decode(url.username());
        let password = url.password().map(percent_decode);
        if !username.is_empty() || password.is_some() {
            self.auth = Auth::Credentials {
                username: if username.is_empty() {
                    "default".into()
                } else {
                    username
                },
                password: Secret::new(password.unwrap_or_default()),
            };
        }

        let database = url
            .query_pairs()
            .find(|(name, _)| name == "database")
            .map(|(_, value)| value.into_owned())
            .or_else(|| {
                let path = percent_decode(url.path().trim_matches('/'));
                (!path.is_empty()).then_some(path)
            });
        if let Some(database) = database {
            self.database = database;
        }

        let _ = url.set_username("");
        let _ = url.set_password(None);
        url.set_path("");
        url.set_query(None);
        url.set_fragment(None);
        self.url = url.as_str().trim_end_matches('/').to_owned();
    }

    /// Sets the database that unqualified table names refer to.
    #[must_use]
    pub fn database(mut self, database: impl Into<String>) -> Self {
        self.database = database.into();
        self
    }

    /// Authenticates as a user with a password.
    #[must_use]
    pub fn credentials(mut self, username: impl Into<String>, password: impl Into<Secret>) -> Self {
        self.auth = Auth::Credentials {
            username: username.into(),
            password: password.into(),
        };
        self
    }

    /// Authenticates with a JWT access token instead of a user and password.
    #[must_use]
    pub fn access_token(mut self, token: impl Into<Secret>) -> Self {
        self.auth = Auth::AccessToken(token.into());
        self
    }

    /// Activates these roles for every statement.
    #[must_use]
    pub fn roles(mut self, roles: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.roles = roles.into_iter().map(Into::into).collect();
        self
    }

    /// Sets how bodies are compressed.
    #[must_use]
    pub const fn compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    /// Trusts the certificate authorities in a PEM file, such as a private CA, in addition to the
    /// root certificates.
    #[must_use]
    pub fn ca_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.tls.ca_file = Some(path.into());
        self
    }

    /// Sets which root certificates TLS trusts.
    #[must_use]
    pub const fn tls_roots(mut self, roots: TlsRoots) -> Self {
        self.tls.roots = roots;
        self
    }

    /// Sets how long opening a TCP connection may take.
    #[must_use]
    pub const fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Sets how long a read or a command may take.
    #[must_use]
    pub const fn query_timeout(mut self, timeout: Duration) -> Self {
        self.query_timeout = Some(timeout);
        self
    }

    /// Lets reads and commands run without a time limit.
    #[must_use]
    pub const fn without_query_timeout(mut self) -> Self {
        self.query_timeout = None;
        self
    }

    /// Sets how long sending a chunk of an insert, and waiting for its acknowledgement, may take.
    #[must_use]
    pub const fn insert_timeout(mut self, timeout: Duration) -> Self {
        self.insert_timeout = Some(timeout);
        self
    }

    /// Sends a ClickHouse setting with every statement.
    #[must_use]
    pub fn setting(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.settings.insert(name.into(), value.into());
        self
    }

    /// Turns the check of row types against the server's columns on or off.
    #[must_use]
    pub const fn validation(mut self, enabled: bool) -> Self {
        self.validation = enabled;
        self
    }

    /// Checks that the configuration can be used, without connecting.
    ///
    /// # Errors
    ///
    /// Fails when the URL isn't an `http://` or `https://` URL with a host, when a setting's name
    /// is reserved, when the CA file can't be read, or when the build lacks a feature the
    /// configuration needs. The message never repeats the URL, which may hold credentials.
    pub fn validate(&self, name: &str) -> Result<()> {
        let invalid = |problem: &str| Error::config(format!("connection `{name}`: {problem}"));

        let url = Url::parse(&self.url)
            .map_err(|error| invalid(&format!("the URL doesn't parse ({error})")))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(invalid("the URL must start with `http://` or `https://`"));
        }
        if url.host_str().is_none_or(str::is_empty) {
            return Err(invalid("the URL has no host"));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(invalid(
                "the URL holds credentials: build the connection with `ConnectionConfig::new`, which moves them \
                 out of the URL, or set them with `credentials`",
            ));
        }
        if self.database.is_empty() {
            return Err(invalid("the database is empty"));
        }
        for setting in self.settings.keys() {
            reserved_setting(setting).map_err(|problem| invalid(&problem))?;
        }
        if let Some(path) = &self.tls.ca_file
            && let Err(error) = std::fs::metadata(path)
        {
            return Err(invalid(&format!(
                "the CA file `{}` can't be read ({error})",
                path.display()
            )));
        }
        if matches!(self.compression, Compression::Lz4) && !cfg!(feature = "lz4") {
            return Err(invalid("LZ4 compression needs the `lz4` feature"));
        }
        if matches!(self.compression, Compression::Zstd(_)) && !cfg!(feature = "zstd") {
            return Err(invalid("Zstandard compression needs the `zstd` feature"));
        }
        if matches!(self.tls.roots, TlsRoots::Native) && !cfg!(feature = "native-roots") {
            return Err(invalid(
                "the operating system's trust store needs the `native-roots` feature",
            ));
        }

        Ok(())
    }

    /// Whether the connection uses TLS.
    #[must_use]
    pub fn is_tls(&self) -> bool {
        self.url.starts_with("https://")
    }

    /// The URL's scheme, host and port, which hold no credentials.
    pub(crate) fn origin(&self) -> String {
        Url::parse(&self.url).map_or_else(
            |_| "<invalid url>".to_owned(),
            |url| url.origin().ascii_serialization(),
        )
    }
}

impl fmt::Debug for ConnectionConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let auth = match &self.auth {
            Auth::Credentials { username, .. } => format!("credentials({username}, [redacted])"),
            Auth::AccessToken(_) => "access_token([redacted])".to_owned(),
        };

        f.debug_struct("ConnectionConfig")
            .field("url", &self.origin())
            .field("database", &self.database)
            .field("auth", &auth)
            .field("roles", &self.roles)
            .field("compression", &self.compression)
            .field("tls", &self.tls)
            .field("connect_timeout", &self.connect_timeout)
            .field("query_timeout", &self.query_timeout)
            .field("insert_timeout", &self.insert_timeout)
            .field("server_side_timeout", &self.server_side_timeout)
            .field("kill_on_timeout", &self.kill_on_timeout)
            .field("pool_idle_timeout", &self.pool_idle_timeout)
            .field("pool_max_idle", &self.pool_max_idle)
            // A setting's value can be sensitive, so only the names are shown.
            .field("settings", &self.settings.keys().collect::<Vec<_>>())
            .field("validation", &self.validation)
            .finish()
    }
}

/// Rejects the names of settings that this crate sets itself, or that would alias a parameter.
pub(crate) fn reserved_setting(name: &str) -> Result<(), String> {
    if name.starts_with("param_") {
        return Err(format!(
            "`{name}` is a query parameter, not a setting: bind it with `param`"
        ));
    }
    if matches!(
        name,
        "query_id" | "database" | "default_format" | "user" | "password"
    ) {
        return Err(format!(
            "`{name}` is set by the connection or the query, not as a setting"
        ));
    }
    if name.is_empty()
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'.')
    {
        return Err(format!("`{name}` isn't a setting name"));
    }

    Ok(())
}

/// Decodes the `%XX` escapes of a URL's user or password.
fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let escaped = (bytes[index] == b'%')
            .then(|| value.get(index + 1..index + 3))
            .flatten()
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        if let Some(byte) = escaped {
            decoded.push(byte);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }

    String::from_utf8_lossy(&decoded).into_owned()
}

/// Where applied migrations are recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationConfig {
    /// The table that records applied migrations, in the connection's database.
    pub table: String,
    /// The table's engine clause. On a replicated cluster, use a `Replicated*` engine so every
    /// replica sees the same record.
    pub engine: String,
}

impl Default for MigrationConfig {
    fn default() -> Self {
        Self {
            table: "clickhouse_migrations".into(),
            engine: "MergeTree".into(),
        }
    }
}

/// The `ClickHouseConfig` section: the application's named ClickHouse connections.
///
/// [`ClickHouseServiceProvider`](crate::ClickHouseServiceProvider) reads it from the environment:
///
/// | Field | Variable | Default |
/// | --- | --- | --- |
/// | `default` | `CLICKHOUSE_CONNECTION` | `default` |
/// | `connections["default"].url` | `CLICKHOUSE_URL` | `http://127.0.0.1:8123` |
/// | `connections["default"].database` | `CLICKHOUSE_DATABASE` | `default` |
/// | `connections["default"].auth` | `CLICKHOUSE_USERNAME`, `CLICKHOUSE_PASSWORD`, or `CLICKHOUSE_ACCESS_TOKEN` | `default`, no password |
/// | `connections["default"].compression` | `CLICKHOUSE_COMPRESSION` (`none`, `lz4`, `zstd`, `auto`) | `auto` |
/// | `connections["default"].tls.ca_file` | `CLICKHOUSE_TLS_CA_FILE` | None |
/// | `connections["default"].tls.roots` | `CLICKHOUSE_TLS_ROOTS` | `webpki` |
/// | `connections["default"].connect_timeout` | `CLICKHOUSE_CONNECT_TIMEOUT` (seconds) | 5 |
/// | `connections["default"].query_timeout` | `CLICKHOUSE_QUERY_TIMEOUT` (seconds, 0 for none) | 30 |
/// | `connections["default"].insert_timeout` | `CLICKHOUSE_INSERT_TIMEOUT` (seconds, 0 for none) | 30 |
/// | `migrations.table` | `CLICKHOUSE_MIGRATIONS_TABLE` | `clickhouse_migrations` |
/// | `flush_interval` | `CLICKHOUSE_FLUSH_INTERVAL` (seconds) | 60 |
///
/// Add more connections in `src/app.rs`:
///
/// ```
/// use laravel::Application;
/// use laravel_rust_clickhouse::{ClickHouseConfig, ClickHouseServiceProvider, ConnectionConfig};
///
/// Application::configure()
///     .with_providers(|providers| {
///         providers.add(ClickHouseServiceProvider::new());
///     })
///     .with_config(|config, env| {
///         config.section_mut::<ClickHouseConfig>().add_connection(
///             "reporting",
///             ConnectionConfig::new(env.get::<String>("REPORTING_CLICKHOUSE_URL").unwrap_or_default()),
///         );
///     });
/// ```
#[derive(Debug, Clone)]
pub struct ClickHouseConfig {
    /// The name of the connection that [`default_connection`](crate::default_connection) returns.
    pub default: String,
    /// The connections, keyed by name.
    pub connections: BTreeMap<String, ConnectionConfig>,
    /// Where applied migrations are recorded.
    pub migrations: MigrationConfig,
    /// How often the server and the queue workers flush every open insert buffer, as a safety net
    /// for the buffers' own time limits. The same tick runs one last time at shutdown.
    pub flush_interval: Duration,
}

impl Default for ClickHouseConfig {
    fn default() -> Self {
        let mut config = Self {
            default: "default".into(),
            connections: BTreeMap::new(),
            migrations: MigrationConfig::default(),
            flush_interval: Duration::from_secs(60),
        };
        config.add_connection("default", ConnectionConfig::new("http://127.0.0.1:8123"));

        config
    }
}

impl ClickHouseConfig {
    /// Reads the section from the environment, starting from its defaults.
    pub fn from_env(env: &Env) -> Self {
        let url: String = env
            .get("CLICKHOUSE_URL")
            .unwrap_or_else(|| "http://127.0.0.1:8123".into());
        let mut connection = ConnectionConfig::new(url);

        if let Some(database) = env.get::<String>("CLICKHOUSE_DATABASE") {
            connection.database = database;
        }
        if let Some(token) = env.get::<Secret>("CLICKHOUSE_ACCESS_TOKEN") {
            connection.auth = Auth::AccessToken(token);
        } else {
            let username = env.get::<String>("CLICKHOUSE_USERNAME");
            let password = env.get::<Secret>("CLICKHOUSE_PASSWORD");
            if username.is_some() || password.is_some() {
                let (url_username, url_password) = match connection.auth {
                    Auth::Credentials { username, password } => (username, password),
                    Auth::AccessToken(_) => ("default".into(), Secret::default()),
                };
                connection.auth = Auth::Credentials {
                    username: username.unwrap_or(url_username),
                    password: password.unwrap_or(url_password),
                };
            }
        }
        if let Some(compression) = env.get("CLICKHOUSE_COMPRESSION") {
            connection.compression = compression;
        }
        if let Some(roots) = env.get("CLICKHOUSE_TLS_ROOTS") {
            connection.tls.roots = roots;
        }
        connection.tls.ca_file = env.get::<PathBuf>("CLICKHOUSE_TLS_CA_FILE");
        if let Some(seconds) = env.get::<u64>("CLICKHOUSE_CONNECT_TIMEOUT") {
            connection.connect_timeout = Duration::from_secs(seconds.max(1));
        }
        if let Some(seconds) = env.get::<u64>("CLICKHOUSE_QUERY_TIMEOUT") {
            connection.query_timeout = (seconds > 0).then(|| Duration::from_secs(seconds));
        }
        if let Some(seconds) = env.get::<u64>("CLICKHOUSE_INSERT_TIMEOUT") {
            connection.insert_timeout = (seconds > 0).then(|| Duration::from_secs(seconds));
        }

        let default: String = env
            .get("CLICKHOUSE_CONNECTION")
            .unwrap_or_else(|| "default".into());
        let mut migrations = MigrationConfig::default();
        if let Some(table) = env.get::<String>("CLICKHOUSE_MIGRATIONS_TABLE") {
            migrations.table = table;
        }

        let mut config = Self {
            default: default.clone(),
            connections: BTreeMap::new(),
            migrations,
            flush_interval: Duration::from_secs(
                env.get::<u64>("CLICKHOUSE_FLUSH_INTERVAL")
                    .unwrap_or(60)
                    .max(1),
            ),
        };
        config.add_connection(default, connection);

        config
    }

    /// Adds a named connection, replacing any connection with the same name.
    pub fn add_connection(
        &mut self,
        name: impl Into<String>,
        connection: ConnectionConfig,
    ) -> &mut Self {
        self.connections.insert(name.into(), connection);

        self
    }

    /// Checks every connection, without connecting.
    ///
    /// # Errors
    ///
    /// Fails when the default connection isn't defined, or when a connection is invalid, as
    /// [`ConnectionConfig::validate`] describes.
    pub fn validate(&self) -> Result<()> {
        if !self.connections.contains_key(&self.default) {
            return Err(Error::config(format!(
                "the default connection `{}` isn't defined",
                self.default
            )));
        }
        for (name, connection) in &self.connections {
            connection.validate(name)?;
        }
        crate::sql::path(&self.migrations.table)
            .map_err(|_| Error::config("the migrations table's name isn't an identifier"))?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_and_database_move_out_of_the_url() {
        let config = ConnectionConfig::new("https://app:s3cr%40t@analytics.internal:8443/ledger");

        assert_eq!(config.url, "https://analytics.internal:8443");
        assert_eq!(config.database, "ledger");
        assert_eq!(
            config.auth,
            Auth::Credentials {
                username: "app".into(),
                password: Secret::new("s3cr@t"),
            }
        );
        assert!(config.is_tls());
        config.validate("analytics").unwrap();
    }

    #[test]
    fn debug_output_redacts_credentials_and_setting_values() {
        let config = ConnectionConfig::new("https://app:hunter2@analytics.internal:8443")
            .setting("s3_secret", "also-hidden")
            .access_token("jwt-token-value");
        let debug = format!("{config:?} {:?}", Secret::new("hunter2"));

        for secret in ["hunter2", "also-hidden", "jwt-token-value"] {
            assert!(!debug.contains(secret), "`{secret}` leaked into {debug}");
        }
        assert!(debug.contains("https://analytics.internal:8443"));
        assert!(debug.contains("s3_secret"));
    }

    #[test]
    fn an_invalid_url_is_reported_without_repeating_it() {
        let config = ConnectionConfig::new("app:hunter2@not a url");
        let error = config.validate("broken").unwrap_err().to_string();

        assert!(error.contains("connection `broken`"));
        assert!(!error.contains("hunter2"));
    }

    #[test]
    fn reserved_settings_are_rejected() {
        for name in ["param_tenant", "query_id", "database", "bad name", ""] {
            let error = ConnectionConfig::new("http://127.0.0.1:8123")
                .setting(name, "1")
                .validate("default");
            assert!(error.is_err(), "`{name}` should be rejected");
        }

        ConnectionConfig::new("http://127.0.0.1:8123")
            .setting("max_threads", "4")
            .validate("default")
            .unwrap();
    }

    #[test]
    fn the_section_reads_the_environment() {
        let env = Env::from_iter([
            ("CLICKHOUSE_URL", "https://analytics.internal:8443"),
            ("CLICKHOUSE_DATABASE", "ledger"),
            ("CLICKHOUSE_USERNAME", "ledger_app"),
            ("CLICKHOUSE_PASSWORD", "hunter2"),
            ("CLICKHOUSE_COMPRESSION", "none"),
            ("CLICKHOUSE_QUERY_TIMEOUT", "0"),
            ("CLICKHOUSE_INSERT_TIMEOUT", "7"),
            ("CLICKHOUSE_CONNECTION", "analytics"),
        ]);
        let config = ClickHouseConfig::from_env(&env);
        let connection = &config.connections["analytics"];

        assert_eq!(config.default, "analytics");
        assert_eq!(connection.database, "ledger");
        assert_eq!(connection.compression, Compression::None);
        assert_eq!(connection.query_timeout, None);
        assert_eq!(connection.insert_timeout, Some(Duration::from_secs(7)));
        assert_eq!(
            connection.auth,
            Auth::Credentials {
                username: "ledger_app".into(),
                password: Secret::new("hunter2"),
            }
        );
        assert!(env.validate().is_ok());
        config.validate().unwrap();
    }

    #[test]
    fn the_default_connection_must_be_defined() {
        let config = ClickHouseConfig {
            default: "missing".into(),
            ..ClickHouseConfig::default()
        };

        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("`missing`")
        );
    }
}
