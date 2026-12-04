//! Typed scalar, single-row, collected and streaming reads, parameters and the fluent builder.

mod common;

use std::time::Duration;

use common::Scratch;
use futures_util::StreamExt;
use laravel_rust_clickhouse::{Compression, Connection, Error, Op, QueryErrorKind, Row, raw};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
struct Event {
    tenant_id: u64,
    account_id: u64,
    version: u64,
    kind: String,
    amount: i64,
}

async fn events(scratch: &Scratch) -> Connection {
    let db = scratch.db.clone();
    db.execute(
        "CREATE TABLE events (tenant_id UInt64, account_id UInt64, version UInt64, kind LowCardinality(String), amount Int64) \
         ENGINE = MergeTree ORDER BY (tenant_id, account_id, version)",
    )
    .await
    .unwrap();

    let rows: Vec<Event> = (0..1_000_u64)
        .map(|n| Event {
            tenant_id: 1 + n % 2,
            account_id: n % 10,
            version: n,
            kind: if n % 3 == 0 { "debit" } else { "credit" }.to_owned(),
            amount: i64::try_from(n).unwrap() - 500,
        })
        .collect();
    let report = db.insert::<Event>("events").send(&rows).await.unwrap();
    assert_eq!(report.rows, 1_000);

    db
}

#[tokio::test]
async fn scalars_single_rows_and_collections_are_typed() {
    let scratch = Scratch::new("reads").await;
    let db = events(&scratch).await;

    let count: u64 = db
        .query("SELECT count() FROM events")
        .scalar()
        .await
        .unwrap();
    assert_eq!(count, 1_000);

    let version: String = db.server_version().await.unwrap();
    assert!(
        version.starts_with("26.8."),
        "the tests are pinned to ClickHouse 26.8, found {version}"
    );

    let first: Event = db
        .query("SELECT * FROM events WHERE version = {version:UInt64}")
        .param("version", 7_u64)
        .one()
        .await
        .unwrap();
    assert_eq!(
        first,
        Event {
            tenant_id: 2,
            account_id: 7,
            version: 7,
            kind: "credit".into(),
            amount: -493,
        }
    );

    let missing: Option<Event> = db
        .query("SELECT * FROM events WHERE version = {version:UInt64}")
        .param("version", 99_999_u64)
        .optional()
        .await
        .unwrap();
    assert_eq!(missing, None);

    let error = db
        .query("SELECT * FROM events WHERE version = {version:UInt64}")
        .param("version", 99_999_u64)
        .one::<Event>()
        .await
        .unwrap_err();
    assert_eq!(error.as_query().unwrap().kind, QueryErrorKind::RowNotFound);

    let (pairs, stats) = db
        .query("SELECT account_id, sum(amount) FROM events WHERE tenant_id = {tenant:UInt64} GROUP BY account_id ORDER BY account_id")
        .param("tenant", 1_u64)
        .all_with_stats::<(u64, i64)>()
        .await
        .unwrap();
    assert_eq!(pairs.len(), 5);
    assert_eq!(pairs[0].0, 0);
    assert_eq!(stats.rows, 5);
    assert!(stats.received_bytes > 0 && stats.decoded_bytes > 0);

    scratch.drop().await;
}

#[tokio::test]
async fn values_are_parameters_and_names_are_identifiers() {
    let scratch = Scratch::new("params").await;
    let db = events(&scratch).await;

    // A value that would end the statement if it were spliced into the SQL is just a string.
    let hostile = "debit' OR 1 = 1; DROP TABLE events; --";
    let matched: u64 = db
        .query("SELECT count() FROM events WHERE kind = {kind:String}")
        .param("kind", hostile)
        .scalar()
        .await
        .unwrap();
    assert_eq!(matched, 0);

    let echoed: String = db
        .query("SELECT {value:String}")
        .param("value", "tab\there, quote ' and backslash \\ and newline\n")
        .scalar()
        .await
        .unwrap();
    assert_eq!(echoed, "tab\there, quote ' and backslash \\ and newline\n");

    // A table chosen at run time is bound as an identifier, never as text.
    let through_identifier: u64 = db
        .query("SELECT count() FROM {table:Identifier} WHERE kind IN {kinds:Array(String)}")
        .ident("table", "events")
        .param("kinds", vec!["debit", "credit"])
        .scalar()
        .await
        .unwrap();
    assert_eq!(through_identifier, 1_000);

    let error = db
        .query("SELECT count() FROM {table:Identifier}")
        .ident("table", "events; DROP TABLE events")
        .scalar::<u64>()
        .await
        .unwrap_err();
    assert_eq!(error.as_query().unwrap().kind, QueryErrorKind::Server);

    // A question mark is text: nothing is bound client-side.
    let question: String = db.query("SELECT 'what?'").scalar().await.unwrap();
    assert_eq!(question, "what?");

    let still_there: u64 = db
        .query("SELECT count() FROM events")
        .scalar()
        .await
        .unwrap();
    assert_eq!(still_there, 1_000);

    assert!(matches!(
        db.query("SELECT 1")
            .param("bad name", 1_u8)
            .scalar::<u8>()
            .await,
        Err(Error::Statement(_))
    ));
    assert!(matches!(
        db.query("SELECT 1")
            .setting("param_x", "1")
            .scalar::<u8>()
            .await,
        Err(Error::Statement(_))
    ));

    scratch.drop().await;
}

#[tokio::test]
async fn the_builder_filters_groups_orders_and_limits() {
    let scratch = Scratch::new("builder").await;
    let db = events(&scratch).await;

    #[derive(Debug, PartialEq, Row, Deserialize)]
    struct Total {
        account_id: u64,
        entries: u64,
        total: i64,
    }

    let totals: Vec<Total> = db
        .table("events")
        .select(["account_id"])
        .select_raw("count() AS entries")
        .select_raw("sum(amount) AS total")
        .prewhere("tenant_id", Op::Eq, 1_u64)
        .where_("kind", Op::Eq, "credit")
        .where_in("account_id", vec![0_u64, 2, 4])
        .where_between("version", 100_u64, 899_u64)
        .where_raw("amount % {modulus:Int64} = 0")
        .param("modulus", 2_i64)
        .group_by(["account_id"])
        .having_raw("entries > 0")
        .order_by_desc(raw("total"))
        .order_by("account_id")
        .limit(2)
        .all()
        .await
        .unwrap();

    let expected: Vec<Total> = db
        .query(
            "SELECT account_id, count() AS entries, sum(amount) AS total FROM events \
             PREWHERE tenant_id = 1 \
             WHERE kind = 'credit' AND account_id IN (0, 2, 4) AND version BETWEEN 100 AND 899 AND amount % 2 = 0 \
             GROUP BY account_id HAVING entries > 0 ORDER BY total DESC, account_id ASC LIMIT 2",
        )
        .all()
        .await
        .unwrap();
    assert_eq!(totals.len(), 2);
    assert_eq!(totals, expected);

    let count = db
        .table("events")
        .where_("kind", Op::Eq, "debit")
        .limit(3)
        .count()
        .await
        .unwrap();
    assert_eq!(count, 334);

    let newest: Event = db
        .table("events")
        .where_("account_id", Op::Eq, 3_u64)
        .order_by_desc("version")
        .one()
        .await
        .unwrap();
    assert_eq!(newest.version, 993);

    // Two rows per account: ClickHouse's `LIMIT n BY`.
    let per_account: Vec<(u64, u64)> = db
        .table("events")
        .select(["account_id", "version"])
        .where_("tenant_id", Op::Eq, 2_u64)
        .order_by("account_id")
        .order_by_desc("version")
        .limit_by(2, ["account_id"])
        .all()
        .await
        .unwrap();
    assert_eq!(per_account.len(), 10);
    assert_eq!(&per_account[..2], &[(1, 991), (1, 981)]);

    let nothing = db
        .table("events")
        .where_in("account_id", Vec::<u64>::new())
        .count()
        .await
        .unwrap();
    assert_eq!(nothing, 0);

    scratch.drop().await;
}

#[tokio::test]
async fn argmax_and_window_functions_run_as_parameterized_sql() {
    let scratch = Scratch::new("analytics").await;
    let db = events(&scratch).await;

    // The latest state of every account: the amount of the row with the highest version.
    let latest: Vec<(u64, i64, u64)> = db
        .query(
            "SELECT account_id, argMax(amount, version) AS latest_amount, max(version) AS latest_version \
             FROM events WHERE tenant_id = {tenant:UInt64} GROUP BY account_id ORDER BY account_id",
        )
        .param("tenant", 2_u64)
        .all()
        .await
        .unwrap();
    assert_eq!(latest.len(), 5);
    assert_eq!(latest[0], (1, 491, 991));
    assert_eq!(latest[4], (9, 499, 999));

    // A running total per account, in version order.
    let running: Vec<(u64, i64, i64)> = db
        .query(
            "SELECT version, amount, \
             sum(amount) OVER (PARTITION BY account_id ORDER BY version ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running \
             FROM events WHERE tenant_id = {tenant:UInt64} AND account_id = {account:UInt64} \
             ORDER BY version LIMIT 3",
        )
        .param("tenant", 2_u64)
        .param("account", 1_u64)
        .all()
        .await
        .unwrap();
    assert_eq!(
        running,
        vec![(1, -499, -499), (11, -489, -988), (21, -479, -1_467)]
    );

    scratch.drop().await;
}

#[tokio::test]
async fn a_stream_decodes_rows_as_they_arrive() {
    let scratch = Scratch::new("stream").await;
    let db = scratch.db.clone();

    let mut stream = db
        .query("SELECT number, toString(number) FROM numbers({rows:UInt64})")
        .param("rows", 250_000_u64)
        .stream::<(u64, String)>()
        .unwrap();

    let mut sum = 0;
    let mut rows = 0;
    while let Some((number, text)) = stream.try_next().await.unwrap() {
        if rows == 0 {
            assert_eq!(text, "0");
        }
        sum += number;
        rows += 1;
    }
    assert_eq!(rows, 250_000);
    assert_eq!(sum, 249_999 * 250_000 / 2);

    let stats = stream.stats();
    assert_eq!(stats.rows, 250_000);
    if cfg!(feature = "lz4") {
        assert!(
            stats.decoded_bytes > stats.received_bytes,
            "LZ4 is on by default: {stats:?}"
        );
    } else {
        assert_eq!(stats.decoded_bytes, stats.received_bytes, "{stats:?}");
    }
    assert_eq!(stats.query_id, stream.query_id());

    // It's also a `futures` stream.
    let evens = db
        .query("SELECT number FROM numbers(100)")
        .stream::<u64>()
        .unwrap()
        .filter_map(|row| async move { row.ok().filter(|number| number % 2 == 0) })
        .count()
        .await;
    assert_eq!(evens, 50);

    let metrics = db.metrics();
    assert_eq!(metrics.reads, 2);
    assert_eq!(metrics.read_rows, 250_100);
    assert!(metrics.read_time > Duration::ZERO);

    scratch.drop().await;
}

#[tokio::test]
async fn a_stream_that_fails_partway_says_how_many_rows_came_first() {
    let scratch = Scratch::new("partial").await;
    // Without compression the server starts its answer with the first block. With it, a query
    // this quick can fail before the first compressed block has left, and then the server
    // reports the error instead of an answer: an error before any row.
    let db = scratch.db.with_compression(Compression::None);

    // The server sends the first blocks, then hits the row that throws.
    let mut stream = db
        .query("SELECT number, throwIf(number = 300000, 'boom') FROM system.numbers LIMIT 400000")
        .setting("max_block_size", "10000")
        .setting("max_threads", "1")
        .setting("http_response_buffer_size", "0")
        .setting("wait_end_of_query", "0")
        .stream::<(u64, u8)>()
        .unwrap();

    let mut rows = 0_u64;
    let error = loop {
        match stream.try_next().await {
            Ok(Some(_)) => rows += 1,
            Ok(None) => panic!("the stream ended cleanly after {rows} rows"),
            Err(error) => break error,
        }
    };

    let query = error.as_query().expect("a query error");
    assert!(rows > 0, "the error arrived before any row: {error}");
    assert!(rows < 400_000);
    assert_eq!(query.rows_yielded, rows);
    assert!(query.is_partial());
    assert_eq!(query.kind, QueryErrorKind::Server);
    assert_eq!(query.code, Some(395), "{error}");
    assert!(
        error
            .to_string()
            .contains(&format!("after yielding {rows} rows"))
    );

    // The stream is over after its error.
    assert!(stream.try_next().await.unwrap().is_none());
    assert_eq!(db.metrics().errors, 1);

    // An error before the first row says so too.
    let error = db
        .query("SELECT * FROM no_such_table")
        .stream::<u64>()
        .unwrap()
        .try_next()
        .await
        .unwrap_err();
    let query = error.as_query().unwrap();
    assert_eq!(
        (query.kind, query.code, query.rows_yielded),
        (QueryErrorKind::Server, Some(60), 0)
    );

    scratch.drop().await;
}
