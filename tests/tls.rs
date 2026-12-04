//! TLS verification, compression and the connect timeout.

mod common;

use std::time::{Duration, Instant};

use common::{ca_file, tls_url, unique};
use laravel_rust_clickhouse::{
    ClickHouseConfig, ClickHouseManager, Compression, ConnectionConfig, Error, QueryErrorKind, Row,
};
use serde::{Deserialize, Serialize};

fn manager_with(name: &str, connection: ConnectionConfig) -> ClickHouseManager {
    let mut config = ClickHouseConfig::default();
    config.add_connection(name, connection);

    ClickHouseManager::new(&config)
}

#[tokio::test]
async fn a_server_whose_ca_is_trusted_is_verified_and_used() {
    let manager = manager_with("tls", ConnectionConfig::new(tls_url()).ca_file(ca_file()));
    let connection = manager.connection("tls").unwrap();
    assert!(connection.config().is_tls());

    connection.ping().await.unwrap();
    let sum: u64 = connection
        .query("SELECT sum(number) FROM numbers(1000)")
        .scalar()
        .await
        .unwrap();
    assert_eq!(sum, 499_500);

    // A tenant handle derived from it keeps the verified transport.
    let version = connection
        .with_database("system")
        .server_version()
        .await
        .unwrap();
    assert!(version.starts_with("26.8."));
}

#[tokio::test]
async fn a_server_with_an_unknown_ca_is_refused() {
    // Without the CA file, only the bundled public roots are trusted, and the test server's
    // certificate isn't signed by any of them.
    let manager = manager_with("untrusted", ConnectionConfig::new(tls_url()));
    let error = manager
        .connection("untrusted")
        .unwrap()
        .ping()
        .await
        .unwrap_err();

    let query = error.as_query().expect("a query error");
    assert_eq!(query.kind, QueryErrorKind::Network, "{error}");
    let chain = format!("{error:?}");
    assert!(
        chain.contains("UnknownIssuer") || chain.contains("certificate"),
        "{chain}"
    );
}

#[tokio::test]
async fn a_certificate_for_another_host_is_refused() {
    // The certificate names `localhost`. The same server reached by IP address doesn't match it,
    // even though its CA is trusted.
    let by_address = tls_url().replace("localhost", "127.0.0.1");
    let manager = manager_with(
        "wrong-host",
        ConnectionConfig::new(by_address).ca_file(ca_file()),
    );
    let error = manager
        .connection("wrong-host")
        .unwrap()
        .ping()
        .await
        .unwrap_err();

    assert_eq!(
        error.as_query().unwrap().kind,
        QueryErrorKind::Network,
        "{error}"
    );
    assert!(
        format!("{error:?}").contains("NotValidForName"),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_ca_file_that_can_t_be_used_is_a_configuration_error() {
    let missing = manager_with(
        "missing",
        ConnectionConfig::new(tls_url()).ca_file("/nonexistent/ca.pem"),
    );
    assert!(
        matches!(missing.connection("missing"), Err(Error::Config(message)) if message.contains("can't be read"))
    );

    // A file that holds no certificate.
    let not_a_certificate = std::env::temp_dir().join(format!("{}.pem", unique("notacert")));
    std::fs::write(&not_a_certificate, "this is not a certificate\n").unwrap();
    let empty = manager_with(
        "empty",
        ConnectionConfig::new(tls_url()).ca_file(&not_a_certificate),
    );
    assert!(
        matches!(empty.connection("empty"), Err(Error::Config(message)) if message.contains("holds no certificates"))
    );
    std::fs::remove_file(&not_a_certificate).unwrap();

    assert!(matches!(
        manager_with("default", ConnectionConfig::new("ftp://localhost")).connection("default"),
        Err(Error::Config(_))
    ));
    assert!(matches!(
        ClickHouseManager::new(&ClickHouseConfig::default()).connection("nope"),
        Err(Error::UnknownConnection(name)) if name == "nope"
    ));
}

#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
struct Line {
    id: u64,
    text: String,
}

#[tokio::test]
async fn every_compression_round_trips_the_same_rows() {
    let mut codecs = vec![("none", Compression::None), ("auto", Compression::Auto)];
    if cfg!(feature = "lz4") {
        codecs.push(("lz4", Compression::Lz4));
    }
    if cfg!(feature = "zstd") {
        codecs.push(("zstd", Compression::Zstd(3)));
    }

    let database = unique("compression");
    let admin = common::manager().default_connection().unwrap();
    admin
        .query("CREATE DATABASE {database:Identifier}")
        .ident("database", &database)
        .execute()
        .await
        .unwrap();

    let lines: Vec<Line> = (0..20_000)
        .map(|id| Line {
            id,
            text: "the quick brown fox jumps over the lazy dog ".repeat(3),
        })
        .collect();

    for (name, compression) in codecs {
        // Over TLS, so compression is exercised inside the encrypted stream too.
        let manager = manager_with(
            name,
            ConnectionConfig::new(tls_url())
                .ca_file(ca_file())
                .database(&database)
                .compression(compression),
        );
        let connection = manager.connection(name).unwrap();
        let table = format!("lines_{name}");
        connection
            .query("CREATE TABLE {table:Identifier} (id UInt64, text String) ENGINE = MergeTree ORDER BY id")
            .ident("table", &table)
            .execute()
            .await
            .unwrap();

        connection
            .insert::<Line>(&table)
            .send(&lines)
            .await
            .unwrap();
        let (read, stats) = connection
            .table(&table)
            .order_by("id")
            .into_query()
            .unwrap()
            .all_with_stats::<Line>()
            .await
            .unwrap();
        assert_eq!(read, lines, "{name}");

        // `Auto` is LZ4 when the `lz4` feature is on, and no compression otherwise.
        let uncompressed = compression == Compression::None
            || (compression == Compression::Auto && !cfg!(feature = "lz4"));
        if uncompressed {
            assert_eq!(
                stats.received_bytes, stats.decoded_bytes,
                "{name}: {stats:?}"
            );
        } else {
            assert!(
                stats.received_bytes * 4 < stats.decoded_bytes,
                "{name}: {stats:?}"
            );
        }
    }

    admin
        .query("DROP DATABASE {database:Identifier} SYNC")
        .ident("database", &database)
        .execute()
        .await
        .unwrap();
}

#[tokio::test]
async fn opening_a_connection_is_bounded_by_the_connect_timeout() {
    // A TEST-NET address: packets to it go nowhere, so only the timeout ends the attempt.
    let manager = manager_with(
        "unreachable",
        ConnectionConfig::new("http://192.0.2.1:8123").connect_timeout(Duration::from_millis(300)),
    );

    let started = Instant::now();
    let error = manager
        .connection("unreachable")
        .unwrap()
        .ping()
        .await
        .unwrap_err();

    assert_eq!(
        error.as_query().unwrap().kind,
        QueryErrorKind::Network,
        "{error}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "took {:?}",
        started.elapsed()
    );
}
