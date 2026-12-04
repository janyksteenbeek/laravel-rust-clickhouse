//! Bulk inserts: buffer bounds, backpressure, failed flushes, and what each failure means.

mod common;

use std::time::{Duration, Instant};

use common::{Proxy, Scratch, closed_port_url};
use laravel_rust_clickhouse::{
    ClickHouseManager, Connection, ConnectionConfig, Error, Idempotency, RetryPolicy, Row,
    WriteOutcome,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
struct Reading {
    id: u64,
    value: i64,
    label: String,
}

fn reading(id: u64) -> Reading {
    Reading {
        id,
        value: i64::try_from(id).unwrap(),
        label: format!("reading-{id:04}"),
    }
}

/// The size of one [`reading`] in RowBinary: two 8-byte integers, and a 12-byte string with its
/// 1-byte length.
const READING_BYTES: u64 = 8 + 8 + 1 + 12;

async fn readings_table(db: &Connection, extra: &str) {
    db.execute(&format!(
        "CREATE TABLE readings (id UInt64, value Int64, label String{extra}) ENGINE = MergeTree ORDER BY id"
    ))
    .await
    .unwrap();
}

async fn count(db: &Connection) -> u64 {
    db.query("SELECT count() FROM readings")
        .scalar()
        .await
        .unwrap()
}

/// A connection to the scratch database that goes through the proxy.
fn through(proxy: &Proxy, scratch: &Scratch) -> Connection {
    let mut config = common::config();
    config.add_connection(
        "proxied",
        ConnectionConfig::new(proxy.url()).database(&scratch.name),
    );

    ClickHouseManager::new(&config)
        .connection("proxied")
        .unwrap()
}

#[tokio::test]
async fn one_insert_sends_a_batch_and_reports_it() {
    let scratch = Scratch::new("insert").await;
    let db = scratch.db.clone();
    readings_table(&db, "").await;

    let rows: Vec<Reading> = (0..5_000).map(reading).collect();
    let report = db
        .insert::<Reading>("readings")
        .query_id("load-1")
        .send(&rows)
        .await
        .unwrap();

    assert_eq!(report.rows, 5_000);
    assert_eq!(report.bytes, 5_000 * READING_BYTES);
    assert_eq!(report.attempts, 1);
    assert_eq!(report.query_id, "load-1");
    assert_eq!(report.deduplication_token, None);
    assert_eq!(count(&db).await, 5_000);

    let empty = db.insert::<Reading>("readings").send(&[]).await.unwrap();
    assert_eq!((empty.rows, empty.attempts), (0, 0));

    let metrics = db.metrics();
    assert_eq!(metrics.written_rows, 5_000);
    assert_eq!(metrics.written_bytes, 5_000 * READING_BYTES);
    assert!(metrics.write_time > Duration::ZERO);

    // A table in another database is named by its path.
    let elsewhere = scratch.manager.default_connection().unwrap();
    elsewhere
        .insert::<Reading>(&format!("{}.readings", scratch.name))
        .send(&[reading(9_999)])
        .await
        .unwrap();
    assert_eq!(count(&db).await, 5_001);

    scratch.drop().await;
}

#[tokio::test]
async fn a_buffer_flushes_at_its_row_bound() {
    let scratch = Scratch::new("rows").await;
    let db = scratch.db.clone();
    readings_table(&db, "").await;

    let buffer = db
        .insert_buffer::<Reading>("readings")
        .max_rows(100)
        .max_bytes(u64::MAX)
        .max_interval(Duration::from_secs(3_600))
        .build()
        .unwrap();

    for id in 0..250 {
        buffer.write(reading(id)).await.unwrap();
        assert!(buffer.stats().buffered_rows <= 100);
    }
    // Two full batches went out on their own. The rest waits for a flush.
    buffer.flush().await.unwrap();
    let stats = buffer.stats();
    assert_eq!(
        (stats.flushes, stats.written_rows, stats.buffered_rows),
        (3, 250, 0)
    );
    assert_eq!(stats.written_bytes, 250 * READING_BYTES);
    assert_eq!(count(&db).await, 250);

    buffer.close().await.unwrap();
    assert!(buffer.is_closed());
    assert!(matches!(
        buffer.write(reading(1)).await,
        Err(Error::Closed(_))
    ));

    scratch.drop().await;
}

#[tokio::test]
async fn a_buffer_flushes_at_its_byte_bound() {
    let scratch = Scratch::new("bytes").await;
    let db = scratch.db.clone();
    readings_table(&db, "").await;

    // Ten readings fit in a batch, and the eleventh starts the next one.
    let buffer = db
        .insert_buffer::<Reading>("readings")
        .max_rows(u64::MAX)
        .max_bytes(10 * READING_BYTES)
        .max_interval(Duration::from_secs(3_600))
        .build()
        .unwrap();

    for id in 0..35 {
        buffer.write(reading(id)).await.unwrap();
        assert!(buffer.stats().buffered_bytes <= 10 * READING_BYTES);
    }
    buffer.close().await.unwrap();

    let stats = buffer.stats();
    assert_eq!((stats.flushes, stats.written_rows), (4, 35));
    assert_eq!(stats.written_bytes, 35 * READING_BYTES);
    assert_eq!(count(&db).await, 35);

    // A single row over the bound still goes out, as a batch of its own.
    let tiny = db
        .insert_buffer::<Reading>("readings")
        .max_bytes(1)
        .max_interval(Duration::from_secs(3_600))
        .build()
        .unwrap();
    tiny.write_all((100..103).map(reading)).await.unwrap();
    tiny.close().await.unwrap();
    assert_eq!(tiny.stats().flushes, 3);
    assert_eq!(count(&db).await, 38);

    scratch.drop().await;
}

#[tokio::test]
async fn a_buffer_flushes_at_its_time_bound() {
    let scratch = Scratch::new("time").await;
    let db = scratch.db.clone();
    readings_table(&db, "").await;

    let buffer = db
        .insert_buffer::<Reading>("readings")
        .max_rows(u64::MAX)
        .max_bytes(u64::MAX)
        .max_interval(Duration::from_millis(200))
        .build()
        .unwrap();

    buffer.write_all((0..7).map(reading)).await.unwrap();
    assert_eq!(count(&db).await, 0, "nothing is sent before a bound is met");

    // No write and no flush call: the timer sends the batch.
    let started = Instant::now();
    while buffer.stats().written_rows < 7 {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the timer never flushed"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        started.elapsed() >= Duration::from_millis(150),
        "flushed after {:?}",
        started.elapsed()
    );
    assert_eq!(count(&db).await, 7);

    // The clock starts again with the next row.
    buffer.write(reading(7)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(buffer.stats().flushes, 2);
    assert_eq!(count(&db).await, 8);

    buffer.close().await.unwrap();
    scratch.drop().await;
}

#[tokio::test]
async fn a_slow_server_slows_the_writers_down() {
    let scratch = Scratch::new("pressure").await;
    readings_table(&scratch.db, "").await;

    let proxy = Proxy::start().await;
    let db = through(&proxy, &scratch);
    // Read the table's columns before the proxy starts holding answers back.
    db.insert::<Reading>("readings")
        .send(&[reading(1_000_000)])
        .await
        .unwrap();
    proxy.delay_answers(Duration::from_millis(300));

    let buffer = db
        .insert_buffer::<Reading>("readings")
        .max_rows(10)
        .max_interval(Duration::from_secs(3_600))
        .build()
        .unwrap();

    // The first ten rows leave at once. The next ten fill the buffer while that batch waits for
    // its answer. Row twenty-one has nowhere to go until the answer arrives.
    let started = Instant::now();
    for id in 0..20 {
        buffer.write(reading(id)).await.unwrap();
    }
    let unblocked = started.elapsed();
    assert!(
        unblocked < Duration::from_millis(250),
        "the first two batches shouldn't wait: {unblocked:?}"
    );

    buffer.write(reading(20)).await.unwrap();
    let blocked = started.elapsed();
    assert!(
        blocked >= Duration::from_millis(250),
        "the write should have waited: {blocked:?}"
    );
    assert!(buffer.stats().buffered_rows <= 10);

    buffer.close().await.unwrap();
    assert_eq!(buffer.stats().written_rows, 21);
    assert_eq!(count(&scratch.db).await, 22);

    scratch.drop().await;
}

#[tokio::test]
async fn a_batch_that_filled_up_behind_another_leaves_when_its_turn_comes() {
    let scratch = Scratch::new("queued").await;
    readings_table(&scratch.db, "").await;

    let proxy = Proxy::start().await;
    let db = through(&proxy, &scratch);
    db.insert::<Reading>("readings")
        .send(&[reading(1_000_000)])
        .await
        .unwrap();
    proxy.delay_answers(Duration::from_millis(300));

    let buffer = db
        .insert_buffer::<Reading>("readings")
        .max_rows(10)
        .max_interval(Duration::from_secs(3_600))
        .build()
        .unwrap();

    // The second batch is full before the first has been answered, and then the writer stops:
    // no later write, flush or timer will send it.
    for id in 0..20 {
        buffer.write(reading(id)).await.unwrap();
    }
    assert_eq!(buffer.stats().buffered_rows, 10);

    let deadline = Instant::now() + Duration::from_secs(5);
    while buffer.stats().written_rows < 20 {
        assert!(
            Instant::now() < deadline,
            "the full batch was never sent: {:?}",
            buffer.stats()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(buffer.stats().flushes, 2);
    assert_eq!(buffer.stats().buffered_rows, 0);
    assert_eq!(count(&scratch.db).await, 21);

    buffer.close().await.unwrap();
    scratch.drop().await;
}

#[tokio::test]
async fn a_rejected_flush_is_a_known_failure_and_nothing_is_lost_silently() {
    let scratch = Scratch::new("rejected").await;
    let db = scratch.db.clone();
    readings_table(&db, ", CONSTRAINT value_is_positive CHECK value >= 0").await;

    let buffer = db
        .insert_buffer::<Reading>("readings")
        .max_rows(3)
        .max_interval(Duration::from_secs(3_600))
        .build()
        .unwrap();

    buffer.write(reading(1)).await.unwrap();
    buffer
        .write(Reading {
            id: 2,
            value: -1,
            label: "breaks the constraint".into(),
        })
        .await
        .unwrap();
    // This write fills the batch, which is sent in the background and rejected by the server.
    buffer.write(reading(3)).await.unwrap();

    // The failure surfaces on the final flush.
    let error = buffer.close().await.unwrap_err();
    let write = error.as_write().expect("a write error");
    assert_eq!(write.outcome, WriteOutcome::Rejected, "{error}");
    assert!(write.is_known_failure() && !write.is_unknown_outcome());
    assert_eq!(write.code, Some(469));
    assert_eq!(
        (write.rows, write.attempts, write.table.as_str()),
        (3, 1, "readings")
    );
    assert!(error.to_string().contains("was rejected (known failure)"));
    // The error names the insert, and never a row's contents.
    assert!(!format!("{write:?}").contains("breaks the constraint"));

    // Every later call reports it again, until the failed rows are taken.
    assert!(matches!(buffer.flush().await, Err(Error::Write(_))));
    assert_eq!(buffer.stats().failed_flushes, 1);
    assert_eq!(count(&db).await, 0, "a rejected batch stores nothing");

    let failed = buffer.take_failed().expect("the failed batch");
    assert_eq!(failed.rows.len(), 3);
    assert_eq!(failed.rows[1].value, -1);
    assert!(buffer.take_failed().is_none());
    buffer.close().await.unwrap();

    // The rows that were fine can be sent again: it's known that none were stored.
    let good: Vec<Reading> = failed
        .rows
        .into_iter()
        .filter(|row| row.value >= 0)
        .collect();
    db.insert::<Reading>("readings").send(&good).await.unwrap();
    assert_eq!(count(&db).await, 2);
    assert_eq!(db.metrics().errors, 1);

    scratch.drop().await;
}

#[tokio::test]
async fn a_failed_background_flush_stops_the_next_write() {
    let scratch = Scratch::new("poisoned").await;
    let db = scratch.db.clone();
    readings_table(&db, ", CONSTRAINT value_is_positive CHECK value >= 0").await;

    let buffer = db
        .insert_buffer::<Reading>("readings")
        .max_rows(2)
        .max_interval(Duration::from_secs(3_600))
        .build()
        .unwrap();

    buffer.write(reading(1)).await.unwrap();
    buffer
        .write(Reading {
            id: 2,
            value: -5,
            label: "bad".into(),
        })
        .await
        .unwrap();

    // The batch fails in the background. Writers find out on their next write.
    let started = Instant::now();
    let error = loop {
        match buffer.write(reading(3)).await {
            Err(error) => break error,
            Ok(()) => {
                assert!(
                    started.elapsed() < Duration::from_secs(5),
                    "the failure never surfaced"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    };
    assert_eq!(error.as_write().unwrap().outcome, WriteOutcome::Rejected);

    // After the failure is taken, the buffer carries on with what it still held.
    let failed = buffer.take_failed().unwrap();
    assert_eq!(failed.rows.len(), 2);
    buffer.write(reading(4)).await.unwrap();
    buffer.close().await.unwrap();

    let stored: Vec<u64> = db
        .query("SELECT id FROM readings ORDER BY id")
        .all()
        .await
        .unwrap();
    assert!(stored.contains(&4) && !stored.contains(&2), "{stored:?}");

    scratch.drop().await;
}

#[tokio::test]
async fn an_insert_that_can_t_connect_was_never_sent_and_is_retried() {
    let url = closed_port_url().await;

    for validation in [true, false] {
        let mut config = common::config();
        config.add_connection(
            "down",
            ConnectionConfig::new(&url)
                .validation(validation)
                .connect_timeout(Duration::from_secs(2)),
        );
        let down = ClickHouseManager::new(&config).connection("down").unwrap();

        let error = down
            .insert::<Reading>("readings")
            .retry(
                RetryPolicy::attempts(3)
                    .backoff(Duration::from_millis(10), Duration::from_millis(20)),
            )
            .send(&[reading(1)])
            .await
            .unwrap_err();
        let write = error.as_write().expect("a write error");

        // No strategy is needed to retry this: nothing can have been stored.
        assert_eq!(
            write.outcome,
            WriteOutcome::NotSent,
            "validation {validation}: {error}"
        );
        assert_eq!(write.attempts, 3);
        assert!(write.is_known_failure());
        assert!(
            error
                .to_string()
                .contains("wasn't sent (known failure) after 3 attempts")
        );
        assert_eq!(down.metrics().write_retries, 2);
    }
}

#[tokio::test]
async fn a_lost_answer_is_an_unknown_outcome_and_isn_t_retried_without_a_strategy() {
    let scratch = Scratch::new("unknown").await;
    readings_table(&scratch.db, "").await;

    let proxy = Proxy::start().await;
    let db = through(&proxy, &scratch);
    let rows: Vec<Reading> = (0..100).map(reading).collect();

    proxy.lose_answers_to_next_inserts(1);
    let error = db
        .insert::<Reading>("readings")
        .send(&rows)
        .await
        .unwrap_err();
    let write = error.as_write().expect("a write error");

    assert_eq!(write.outcome, WriteOutcome::Unknown, "{error}");
    assert!(write.is_unknown_outcome() && !write.is_known_failure());
    assert_eq!(
        write.attempts, 1,
        "an unknown outcome must not be retried by default"
    );
    assert_eq!(proxy.inserts_seen(), 1);
    assert!(error.to_string().contains("unknown commit outcome"));

    // The insert failed as far as the client can tell, and the server stored every row. That's
    // why a blind retry would be wrong.
    assert_eq!(count(&scratch.db).await, 100);

    // The same through a buffer: the final flush reports it, and the rows come back with it.
    proxy.lose_answers_to_next_inserts(1);
    let buffer = db.insert_buffer::<Reading>("readings").build().unwrap();
    buffer.write_all((100..150).map(reading)).await.unwrap();
    let error = buffer.close().await.unwrap_err();
    assert_eq!(error.as_write().unwrap().outcome, WriteOutcome::Unknown);
    assert_eq!(buffer.take_failed().unwrap().rows.len(), 50);
    assert_eq!(count(&scratch.db).await, 150);

    scratch.drop().await;
}

#[tokio::test]
async fn a_deduplication_token_makes_retrying_an_unknown_outcome_safe() {
    let scratch = Scratch::new("dedup").await;
    scratch
        .db
        .execute(
            "CREATE TABLE readings (id UInt64, value Int64, label String) ENGINE = MergeTree ORDER BY id \
             SETTINGS non_replicated_deduplication_window = 100",
        )
        .await
        .unwrap();

    let proxy = Proxy::start().await;
    let db = through(&proxy, &scratch);
    let rows: Vec<Reading> = (0..100).map(reading).collect();

    // The first attempt is stored and its answer is lost. The second carries the same token,
    // so the server recognizes it and stores nothing more.
    proxy.lose_answers_to_next_inserts(1);
    let report = db
        .insert::<Reading>("readings")
        .idempotency(Idempotency::DeduplicationToken)
        .retry(
            RetryPolicy::attempts(3).backoff(Duration::from_millis(10), Duration::from_millis(20)),
        )
        .send(&rows)
        .await
        .unwrap();

    assert_eq!(report.attempts, 2);
    assert!(report.query_id.ends_with("-retry1"), "{}", report.query_id);
    assert!(report.deduplication_token.is_some());
    assert_eq!(proxy.inserts_seen(), 2);
    assert_eq!(
        count(&scratch.db).await,
        100,
        "the retry must not duplicate the rows"
    );

    // A buffer gives each batch a token of its own, shared by that batch's attempts.
    proxy.lose_answers_to_next_inserts(1);
    let buffer = db
        .insert_buffer::<Reading>("readings")
        .max_rows(50)
        .max_interval(Duration::from_secs(3_600))
        .idempotency(Idempotency::DeduplicationToken)
        .retry(
            RetryPolicy::attempts(3).backoff(Duration::from_millis(10), Duration::from_millis(20)),
        )
        .build()
        .unwrap();
    buffer.write_all((100..200).map(reading)).await.unwrap();
    buffer.close().await.unwrap();
    assert_eq!(buffer.stats().written_rows, 100);
    assert_eq!(count(&scratch.db).await, 200);

    // A batch that failed with an unknown outcome can be sent again later under its token.
    proxy.lose_answers_to_next_inserts(1);
    let later: Vec<Reading> = (200..230).map(reading).collect();
    let error = db
        .insert::<Reading>("readings")
        .idempotency(Idempotency::DeduplicationToken)
        .retry(RetryPolicy::never())
        .send(&later)
        .await
        .unwrap_err();
    let write = error.as_write().unwrap();
    assert_eq!(write.outcome, WriteOutcome::Unknown);
    let token = write
        .deduplication_token
        .clone()
        .expect("the failed batch's token");

    db.insert::<Reading>("readings")
        .deduplication_token(token)
        .send(&later)
        .await
        .unwrap();
    assert_eq!(count(&scratch.db).await, 230);

    scratch.drop().await;
}

#[tokio::test]
async fn an_asserted_strategy_retries_and_the_table_has_to_absorb_the_repeat() {
    let scratch = Scratch::new("asserted").await;
    // A ReplacingMergeTree keyed by `id` keeps one row per reading, however often it's sent.
    scratch
        .db
        .execute("CREATE TABLE readings (id UInt64, value Int64, label String) ENGINE = ReplacingMergeTree ORDER BY id")
        .await
        .unwrap();

    let proxy = Proxy::start().await;
    let db = through(&proxy, &scratch);
    let rows: Vec<Reading> = (0..40).map(reading).collect();

    proxy.lose_answers_to_next_inserts(1);
    let report = db
        .insert::<Reading>("readings")
        .idempotency(Idempotency::AssertedByCaller)
        .retry(
            RetryPolicy::attempts(2).backoff(Duration::from_millis(10), Duration::from_millis(10)),
        )
        .send(&rows)
        .await
        .unwrap();
    assert_eq!(report.attempts, 2);
    assert_eq!(report.deduplication_token, None);

    let physical = count(&scratch.db).await;
    let merged = scratch.db.table("readings").final_().count().await.unwrap();
    assert_eq!(physical, 80, "both attempts were stored");
    assert_eq!(merged, 40, "and the table reads as one copy");

    scratch.drop().await;
}

#[tokio::test]
async fn insert_mistakes_are_caught_before_anything_is_sent() {
    let scratch = Scratch::new("mistakes").await;
    let db = scratch.db.clone();
    readings_table(&db, "").await;

    assert!(matches!(
        db.insert::<Reading>("").send(&[reading(1)]).await,
        Err(Error::Statement(_))
    ));
    assert!(matches!(
        db.insert::<Reading>("readings")
            .setting("insert_deduplication_token", "x")
            .send(&[reading(1)])
            .await,
        Err(Error::Statement(_))
    ));
    assert!(
        db.insert_buffer::<Reading>("readings")
            .setting("query_id", "x")
            .build()
            .is_err()
    );

    // A table that doesn't exist is the server's answer, so it's a known failure.
    let error = db
        .insert::<Reading>("no_such_table")
        .send(&[reading(1)])
        .await
        .unwrap_err();
    let write = error.as_write().unwrap();
    assert_eq!(
        (write.outcome, write.code, write.attempts),
        (WriteOutcome::Rejected, Some(60), 1)
    );

    assert_eq!(count(&db).await, 0);
    scratch.drop().await;
}
