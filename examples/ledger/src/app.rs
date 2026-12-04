use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_rust_clickhouse::{ClickHouseConfig, ClickHouseServiceProvider, ConnectionConfig};

// Embeds every `.sql` file in `database/clickhouse` as a migration, ordered by file name.
laravel_rust_clickhouse::migrations!(pub fn migrations = "database/clickhouse");

/// Configures the application.
pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_providers(|providers| {
            // Registers the `default` connection from the `CLICKHOUSE_*` variables, the
            // `clickhouse:migrate` command, and the tick that flushes insert buffers.
            providers.add(ClickHouseServiceProvider::new().with_migrations(migrations()));
        })
        .with_config(|config, env| {
            // A second named connection, for long reports: the same server, with its own limits.
            let url = env
                .get::<String>("CLICKHOUSE_REPORTING_URL")
                .or_else(|| env.get::<String>("CLICKHOUSE_URL"))
                .unwrap_or_else(|| "http://127.0.0.1:8123".to_owned());
            let database = env
                .get::<String>("CLICKHOUSE_DATABASE")
                .unwrap_or_else(|| "default".to_owned());

            config.section_mut::<ClickHouseConfig>().add_connection(
                "reporting",
                ConnectionConfig::new(url)
                    .database(database)
                    .query_timeout(std::time::Duration::from_secs(120))
                    .setting("max_threads", "2"),
            );
        })
}
