//! The service provider that wires the crate into a Laravel application.

use std::collections::BTreeMap;

use laravel::config::{Config, Env};
use laravel::container::{Container, Inject, Registrar};
use laravel::foundation::ServiceProvider;

use crate::commands::{Migrate, MigrateStatus};
use crate::config::ClickHouseConfig;
use crate::connection::{ClickHouseManager, Connection};
use crate::migrate::Migrations;

/// The name of the tick that flushes insert buffers, for `Application::tick` in tests.
pub const FLUSH_TICK: &str = "clickhouse:flush";

/// The migrations the application registered, by connection. `None` is the default connection.
#[derive(Debug, Clone, Default)]
pub struct RegisteredMigrations {
    by_connection: BTreeMap<Option<String>, Migrations>,
}

impl RegisteredMigrations {
    /// The migrations for a connection. The default connection also gets the ones registered
    /// without a name.
    #[must_use]
    pub fn for_connection(&self, name: &str, default_name: &str) -> Migrations {
        let named = self
            .by_connection
            .get(&Some(name.to_owned()))
            .cloned()
            .unwrap_or_default();
        if name != default_name {
            return named;
        }

        self.by_connection
            .get(&None)
            .cloned()
            .unwrap_or_default()
            .merge(named)
    }
}

/// Wires ClickHouse into a Laravel application.
///
/// Register it in `src/app.rs`:
///
/// ```
/// use laravel::Application;
/// use laravel_rust_clickhouse::ClickHouseServiceProvider;
///
/// Application::configure().with_providers(|providers| {
///     providers.add(ClickHouseServiceProvider::new());
/// });
/// ```
///
/// The provider:
///
/// - sets the [`ClickHouseConfig`] section from the `CLICKHOUSE_*` environment variables, which
///   the application's `with_config` callback can then change;
/// - binds [`ClickHouseManager`] in the service container, built from that section without
///   opening a connection;
/// - registers the `clickhouse:migrate` and `clickhouse:migrate:status` commands;
/// - registers the `clickhouse:flush` tick, which flushes every open insert buffer on an
///   interval and one last time at shutdown, after in-flight requests and jobs have finished;
/// - checks the configuration at boot, so a bad URL or an unreadable CA file stops the
///   application at startup and not at the first query.
#[derive(Debug, Clone, Default)]
pub struct ClickHouseServiceProvider {
    migrations: RegisteredMigrations,
}

impl ClickHouseServiceProvider {
    /// The provider, with no migrations.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers the migrations `clickhouse:migrate` runs on the default connection.
    ///
    /// ```
    /// use laravel_rust_clickhouse::{ClickHouseServiceProvider, Migrations};
    ///
    /// let migrations = Migrations::new().add("2026_12_01_000000_create_entries", "SELECT 1");
    /// let provider = ClickHouseServiceProvider::new().with_migrations(migrations);
    /// # let _ = provider;
    /// ```
    #[must_use]
    pub fn with_migrations(mut self, migrations: Migrations) -> Self {
        let registered = self.migrations.by_connection.entry(None).or_default();
        *registered = std::mem::take(registered).merge(migrations);
        self
    }

    /// Registers the migrations `clickhouse:migrate --connection <name>` runs on a named
    /// connection.
    #[must_use]
    pub fn with_migrations_for(
        mut self,
        connection: impl Into<String>,
        migrations: Migrations,
    ) -> Self {
        let registered = self
            .migrations
            .by_connection
            .entry(Some(connection.into()))
            .or_default();
        *registered = std::mem::take(registered).merge(migrations);
        self
    }
}

impl ServiceProvider for ClickHouseServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.set(ClickHouseConfig::from_env(env));
    }

    fn register(&self, app: &mut Registrar) {
        let config = app.config().section::<ClickHouseConfig>().clone();

        app.instance(ClickHouseManager::new(&config));
        app.instance(self.migrations.clone());

        app.commands().add::<Migrate>();
        app.commands().add::<MigrateStatus>();

        app.ticks()
            .every(config.flush_interval, flush_buffers)
            .name(FLUSH_TICK)
            .run_on_shutdown();
    }

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        app.config().section::<ClickHouseConfig>().validate()?;

        Ok(())
    }
}

/// Flushes every open insert buffer. The framework runs it on an interval in the server and the
/// queue workers, and once more at shutdown.
async fn flush_buffers(manager: Inject<ClickHouseManager>) -> laravel::Result<()> {
    manager.flush().await?;

    Ok(())
}

/// The default ClickHouse connection of the running application, without opening it.
///
/// It works anywhere the application's context is available: in a handler, a command, a job or
/// a tick.
///
/// ```no_run
/// # async fn example() -> laravel::Result<()> {
/// let entries: u64 = laravel_rust_clickhouse::default_connection()
///     .await?
///     .query("SELECT count() FROM entries")
///     .scalar()
///     .await?;
/// # let _ = entries;
/// # Ok(()) }
/// ```
///
/// # Errors
///
/// Fails when the provider isn't registered, or when the default connection isn't defined or
/// its configuration is invalid.
pub async fn default_connection() -> laravel::Result<Connection> {
    let manager = laravel::resolve::<ClickHouseManager>().await?;

    Ok(manager.default_connection()?)
}

/// A named ClickHouse connection of the running application, without opening it.
///
/// # Errors
///
/// Fails when the provider isn't registered, or when the name isn't defined or its
/// configuration is invalid.
pub async fn connection(name: &str) -> laravel::Result<Connection> {
    let manager = laravel::resolve::<ClickHouseManager>().await?;

    Ok(manager.connection(name)?)
}
