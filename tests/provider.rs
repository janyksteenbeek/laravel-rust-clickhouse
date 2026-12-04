//! The service provider inside a Laravel application: configuration, the container, the
//! commands and graceful shutdown.

mod common;

use std::time::Duration;

use common::{manager, unique, url};
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use laravel_rust_clickhouse::{
    ClickHouseConfig, ClickHouseManager, ClickHouseServiceProvider, ConnectionConfig, Error,
    FLUSH_TICK, Row,
};
use serde::{Deserialize, Serialize};

laravel_rust_clickhouse::migrations!(fn migrations = "tests/fixtures/migrations");

fn configure() -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_env("CLICKHOUSE_URL", url())
        .with_providers(|providers| {
            providers.add(ClickHouseServiceProvider::new().with_migrations(migrations()));
        })
}

fn create() -> Application {
    configure().create()
}

/// An application whose default connection is bound to a database of its own.
fn create_in(database: &str) -> Application {
    configure()
        .with_env("CLICKHOUSE_DATABASE", database)
        .create()
}

async fn drop_database(name: &str) {
    manager()
        .default_connection()
        .unwrap()
        .query("DROP DATABASE IF EXISTS {database:Identifier} SYNC")
        .ident("database", name)
        .execute()
        .await
        .unwrap();
}

#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
struct Reading {
    sensor_id: u64,
    recorded_at: laravel_rust_clickhouse::types::DateTime64<3>,
    value: laravel_rust_clickhouse::types::Decimal64<4>,
    note: String,
    unit: String,
}

fn reading(sensor_id: u64) -> Reading {
    Reading {
        sensor_id,
        recorded_at: laravel_rust_clickhouse::types::DateTime64::from_ticks(1_764_849_600_000),
        value: "21.5".parse().unwrap(),
        note: String::new(),
        unit: "C".into(),
    }
}

#[laravel::test(app = create)]
async fn the_provider_binds_a_manager_built_from_the_environment(app: Application) {
    let manager = app.resolve::<ClickHouseManager>().await;

    assert_eq!(manager.default_name(), "default");
    assert_eq!(manager.connection_names(), ["default"]);

    let connection = manager.default_connection().unwrap();
    assert_eq!(connection.config().url, url());
    assert_eq!(connection.database(), "default");
    connection.ping().await.unwrap();

    // Every lookup returns a handle to the same connection, which shares one set of counters.
    let again = manager.connection("default").unwrap();
    assert_eq!(again.metrics().reads, 1);
    assert_eq!(manager.metrics()["default"].reads, 1);

    assert!(matches!(
        manager.connection("reporting"),
        Err(Error::UnknownConnection(_))
    ));
}

fn create_with_two_connections() -> Application {
    configure()
        .with_envs([
            ("CLICKHOUSE_CONNECTION", "analytics"),
            ("CLICKHOUSE_USERNAME", "default"),
            ("CLICKHOUSE_PASSWORD", ""),
            ("CLICKHOUSE_QUERY_TIMEOUT", "7"),
            ("CLICKHOUSE_COMPRESSION", "none"),
        ])
        .with_config(|config, _env| {
            config.section_mut::<ClickHouseConfig>().add_connection(
                "system",
                ConnectionConfig::new(url())
                    .database("system")
                    .setting("max_result_rows", "5"),
            );
        })
        .create()
}

#[laravel::test(app = create_with_two_connections)]
async fn connections_are_named_in_configuration(app: Application) {
    let manager = app.resolve::<ClickHouseManager>().await;
    assert_eq!(manager.default_name(), "analytics");
    assert_eq!(manager.connection_names(), ["analytics", "system"]);

    let analytics = manager.default_connection().unwrap();
    assert_eq!(analytics.name(), "analytics");
    assert_eq!(
        analytics.config().query_timeout,
        Some(Duration::from_secs(7))
    );
    assert_eq!(
        analytics
            .query("SELECT currentDatabase()")
            .scalar::<String>()
            .await
            .unwrap(),
        "default"
    );

    let system = manager.connection("system").unwrap();
    assert_eq!(
        system
            .query("SELECT currentDatabase()")
            .scalar::<String>()
            .await
            .unwrap(),
        "system"
    );
    // The connection's own setting travels with every statement.
    let limited = system
        .query("SELECT number FROM numbers(100)")
        .all::<u64>()
        .await
        .unwrap_err();
    assert_eq!(limited.as_query().unwrap().code, Some(396), "{limited}");

    // A connection added at run time is found by later lookups.
    manager.add_connection("late", ConnectionConfig::new(url()));
    manager.connection("late").unwrap().ping().await.unwrap();
    manager.remove_connection("late");
    assert!(manager.connection("late").is_err());
}

#[tokio::test]
async fn a_bad_configuration_stops_the_application_at_boot() {
    let result = configure()
        .with_env("CLICKHOUSE_URL", "ftp://app:hunter2@clickhouse.internal")
        .create()
        .boot()
        .await;

    let error = result.expect_err("boot should fail").to_string();
    assert!(
        error.contains("must start with `http://` or `https://`"),
        "{error}"
    );
    assert!(!error.contains("hunter2"), "{error}");
}

#[tokio::test]
async fn the_commands_migrate_and_report_status() {
    let database = unique("commands");
    let app = create_in(&database);

    app.command("clickhouse:migrate:status --connection nope")
        .await
        .assert_failed();

    app.command("clickhouse:migrate --create-database")
        .await
        .assert_successful()
        // Progress is written to stderr, as the framework's own commands do.
        .assert_error_output_contains("2026_12_01_000000_create_readings")
        .assert_error_output_contains("Applied 2 ClickHouse migrations.");

    app.command("clickhouse:migrate")
        .await
        .assert_successful()
        .assert_error_output_contains("Nothing to migrate.");

    app.command("clickhouse:migrate:status")
        .await
        .assert_successful()
        .assert_output_contains("2026_12_02_000000_add_unit_and_daily_totals")
        .assert_output_contains("Ran");

    let manager = app.resolve::<ClickHouseManager>().await;
    let tables: Vec<String> = manager
        .default_connection()
        .unwrap()
        .query("SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name")
        .all()
        .await
        .unwrap();
    assert_eq!(
        tables,
        ["clickhouse_migrations", "daily_totals", "readings"]
    );

    drop_database(&database).await;
}

#[tokio::test]
async fn buffers_are_flushed_by_the_tick_and_closed_at_shutdown() {
    let database = unique("shutdown");
    let app = create_in(&database);
    app.command("clickhouse:migrate --create-database")
        .await
        .assert_successful();

    let manager = app.resolve::<ClickHouseManager>().await;
    let connection = manager.default_connection().unwrap();
    let count = async || {
        connection
            .query("SELECT count() FROM readings")
            .scalar::<u64>()
            .await
            .unwrap()
    };

    // Bounds no test will reach, so only the tick and the shutdown can send these rows.
    let buffer = connection
        .insert_buffer::<Reading>("readings")
        .max_rows(1_000_000)
        .max_interval(Duration::from_secs(3_600))
        .build()
        .unwrap();
    let second = connection
        .insert_buffer::<Reading>("readings")
        .max_rows(1_000_000)
        .max_interval(Duration::from_secs(3_600))
        .build()
        .unwrap();

    buffer.write_all((0..40).map(reading)).await.unwrap();
    second.write_all((40..50).map(reading)).await.unwrap();
    assert_eq!(count().await, 0);

    // The tick the framework runs on an interval, and once more when the process stops.
    app.tick(FLUSH_TICK).await.unwrap();
    assert_eq!(count().await, 50);
    assert!(!buffer.is_closed());

    // Rows written after the last tick are sent by the shutdown itself.
    buffer.write_all((50..75).map(reading)).await.unwrap();
    manager.shutdown().await.unwrap();
    assert_eq!(count().await, 75);
    assert!(manager.is_shut_down());
    assert!(buffer.is_closed() && second.is_closed());
    assert_eq!(buffer.stats().buffered_rows, 0);

    // A shut-down manager takes no more buffered rows, and still answers queries, so requests
    // that are finishing can finish.
    assert!(matches!(
        buffer.write(reading(99)).await,
        Err(Error::Closed(_))
    ));
    assert!(matches!(
        connection.insert_buffer::<Reading>("readings").build(),
        Err(Error::Closed(_))
    ));
    connection
        .insert::<Reading>("readings")
        .send(&[reading(100)])
        .await
        .unwrap();
    assert_eq!(count().await, 76);

    // Shutting down twice, and ticking afterwards, is harmless.
    manager.shutdown().await.unwrap();
    app.tick(FLUSH_TICK).await.unwrap();

    drop_database(&database).await;
}

#[tokio::test]
async fn a_failed_flush_at_shutdown_is_reported_and_keeps_its_rows() {
    let database = unique("shutdownfail");
    let app = create_in(&database);
    app.command("clickhouse:migrate --create-database")
        .await
        .assert_successful();

    let manager = app.resolve::<ClickHouseManager>().await;
    let connection = manager.default_connection().unwrap();
    connection
        .execute("ALTER TABLE readings ADD CONSTRAINT known_unit CHECK unit IN ('C', 'F')")
        .await
        .unwrap();

    let buffer = connection
        .insert_buffer::<Reading>("readings")
        .max_interval(Duration::from_secs(3_600))
        .build()
        .unwrap();
    buffer.write(reading(1)).await.unwrap();
    buffer
        .write(Reading {
            unit: "K".into(),
            ..reading(2)
        })
        .await
        .unwrap();

    // The tick reports the failure to the framework, which logs it.
    let error = app
        .tick(FLUSH_TICK)
        .await
        .expect_err("the flush should fail");
    assert!(
        error.to_string().contains("was rejected (known failure)"),
        "{error}"
    );

    // Shutdown reports it too, and the rows are still there to be taken.
    let error = manager.shutdown().await.unwrap_err();
    assert!(error.as_write().unwrap().is_known_failure());
    let failed = buffer.take_failed().expect("the failed batch");
    assert_eq!(failed.rows.len(), 2);

    drop_database(&database).await;
}
