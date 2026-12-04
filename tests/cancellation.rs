//! Query IDs, timeouts and cancellation.

mod common;

use std::time::{Duration, Instant};

use common::manager;
use laravel_rust_clickhouse::{Compression, Connection, QueryErrorKind};

/// A query that takes about thirty seconds if nothing stops it.
const SLOW: &str = "SELECT sum(sleepEachRow(0.5)) FROM numbers(60) SETTINGS max_block_size = 1";

async fn is_running(connection: &Connection, query_id: &str) -> bool {
    connection
        .query("SELECT count() FROM system.processes WHERE query_id = {id:String}")
        .param("id", query_id)
        .scalar::<u64>()
        .await
        .unwrap()
        > 0
}

async fn wait_until(mut condition: impl AsyncFnMut() -> bool, what: &str) {
    let started = Instant::now();
    while !condition().await {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "timed out waiting until {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn a_running_query_is_cancelled_by_its_handle() {
    let connection = manager().default_connection().unwrap();

    let query = connection.query(SLOW).without_timeout();
    let cancel = query.cancel_handle();
    let query_id = query.id().to_owned();
    assert_eq!(cancel.query_id(), query_id);

    let started = Instant::now();
    let running = tokio::spawn(async move { query.scalar::<u64>().await });

    wait_until(
        async || is_running(&connection, &query_id).await,
        "the query is running",
    )
    .await;
    cancel.cancel().await.unwrap();

    let error = running.await.unwrap().unwrap_err();
    let query = error.as_query().expect("a query error");
    assert_eq!(query.kind, QueryErrorKind::Cancelled, "{error}");
    assert_eq!(query.code, Some(394));
    assert_eq!(query.query_id, query_id);
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "cancelling took {:?}",
        started.elapsed()
    );

    wait_until(
        async || !is_running(&connection, &query_id).await,
        "the server dropped the query",
    )
    .await;

    // Cancelling a query that's gone does nothing.
    cancel.cancel().await.unwrap();
}

#[tokio::test]
async fn a_query_past_its_timeout_fails_and_is_killed_on_the_server() {
    // The server's own limit is off here, so it's the client's timeout that fires and the
    // client's `KILL QUERY` that stops the work.
    let mut config = common::config();
    config
        .connections
        .get_mut("default")
        .unwrap()
        .server_side_timeout = false;
    let connection = laravel_rust_clickhouse::ClickHouseManager::new(&config)
        .default_connection()
        .unwrap();

    let query = connection.query(SLOW).timeout(Duration::from_millis(400));
    let query_id = query.id().to_owned();

    let started = Instant::now();
    let error = query.scalar::<u64>().await.unwrap_err();
    let elapsed = started.elapsed();

    let query = error.as_query().expect("a query error");
    assert_eq!(query.kind, QueryErrorKind::Timeout, "{error}");
    assert_eq!(query.query_id, query_id);
    assert!(
        elapsed >= Duration::from_millis(400) && elapsed < Duration::from_secs(5),
        "{elapsed:?}"
    );

    wait_until(
        async || !is_running(&connection, &query_id).await,
        "the server dropped the query",
    )
    .await;
    assert_eq!(connection.metrics().errors, 1);
}

#[tokio::test]
async fn the_server_enforces_the_timeout_too() {
    let connection = manager().default_connection().unwrap();

    // The client would wait ten seconds. The server is told one, and answers with its own error.
    let error = connection
        .query(SLOW)
        .timeout(Duration::from_secs(10))
        .setting("max_execution_time", "1")
        .scalar::<u64>()
        .await
        .unwrap_err();

    let query = error.as_query().unwrap();
    assert_eq!(
        (query.kind, query.code),
        (QueryErrorKind::Timeout, Some(159)),
        "{error}"
    );
}

#[tokio::test]
async fn a_stream_times_out_between_rows_and_can_be_cancelled() {
    // Without compression the server sends each row as soon as it has it.
    let connection = manager()
        .default_connection()
        .unwrap()
        .with_compression(Compression::None);

    // One row arrives at once, then the server stalls for longer than the stream waits.
    let mut stream = connection
        .query(
            "SELECT toUInt64(0) UNION ALL SELECT toUInt64(1 + sleepEachRow(3)) FROM numbers(2) \
             SETTINGS max_block_size = 1, http_response_buffer_size = 0",
        )
        .timeout(Duration::from_millis(500))
        .stream::<u64>()
        .unwrap();
    let query_id = stream.query_id().to_owned();

    assert_eq!(stream.try_next().await.unwrap(), Some(0));
    let error = stream.try_next().await.unwrap_err();
    let query = error.as_query().unwrap();
    assert_eq!(query.kind, QueryErrorKind::Timeout, "{error}");
    assert_eq!(query.rows_yielded, 1);
    assert!(stream.try_next().await.unwrap().is_none());
    wait_until(
        async || !is_running(&connection, &query_id).await,
        "the server dropped the query",
    )
    .await;

    // Cancelling a stream closes it and stops the query.
    let mut stream = connection
        .query("SELECT number + sleepEachRow(0.2) FROM numbers(150) SETTINGS max_block_size = 1, http_response_buffer_size = 0")
        .without_timeout()
        .stream::<u64>()
        .unwrap();
    let query_id = stream.query_id().to_owned();
    assert_eq!(stream.try_next().await.unwrap(), Some(0));
    assert!(is_running(&connection, &query_id).await);

    stream.cancel().await.unwrap();
    wait_until(
        async || !is_running(&connection, &query_id).await,
        "the server dropped the query",
    )
    .await;
}

#[tokio::test]
async fn a_stream_may_run_longer_than_its_timeout_while_rows_keep_arriving() {
    let connection = manager()
        .default_connection()
        .unwrap()
        .with_compression(Compression::None);

    // The query takes about two seconds, and a row arrives every tenth of one. The timeout is
    // the longest wait for a row, so it never ends this stream, on either side.
    let started = std::time::Instant::now();
    let mut stream = connection
        .query(
            "SELECT toUInt64(number + sleepEachRow(0.1)) FROM numbers(20) \
             SETTINGS max_block_size = 1, http_response_buffer_size = 0",
        )
        .timeout(Duration::from_millis(700))
        .stream::<u64>()
        .unwrap();

    let mut rows = 0;
    while let Some(number) = stream.try_next().await.unwrap() {
        assert_eq!(number, rows);
        rows += 1;
    }
    assert_eq!(rows, 20);
    assert!(
        started.elapsed() > Duration::from_millis(1_400),
        "{:?}",
        started.elapsed()
    );

    // A whole-result read with the same timeout is bounded as a whole.
    let error = connection
        .query("SELECT toUInt64(number + sleepEachRow(0.1)) FROM numbers(20) SETTINGS max_block_size = 1")
        .timeout(Duration::from_millis(700))
        .all::<u64>()
        .await
        .unwrap_err();
    assert_eq!(
        error.as_query().unwrap().kind,
        QueryErrorKind::Timeout,
        "{error}"
    );
}

#[tokio::test]
async fn a_query_id_can_be_chosen_and_is_what_the_server_records() {
    let connection = manager().default_connection().unwrap();
    let query_id = format!("ledger.export:{}", uuid::Uuid::new_v4());

    let query = connection.query("SELECT 42").query_id(&query_id);
    assert_eq!(query.id(), query_id);
    assert_eq!(query.scalar::<u8>().await.unwrap(), 42);

    connection.execute("SYSTEM FLUSH LOGS").await.unwrap();
    let recorded: u64 = connection
        .query("SELECT count() FROM system.query_log WHERE query_id = {id:String} AND type = 'QueryFinish'")
        .param("id", query_id.as_str())
        .scalar()
        .await
        .unwrap();
    assert_eq!(recorded, 1);

    // Generated IDs differ from query to query.
    assert_ne!(
        connection.query("SELECT 1").id(),
        connection.query("SELECT 1").id()
    );

    assert!(
        connection
            .query("SELECT 1")
            .query_id("it's not valid")
            .scalar::<u8>()
            .await
            .is_err()
    );
}
