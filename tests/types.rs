//! Typed round trips: every value comes back exactly as it went in.

mod common;

use common::Scratch;
use laravel_rust_clickhouse::types::{DateTime64, Decimal64, Decimal128};
use laravel_rust_clickhouse::{Op, QueryErrorKind, Row, Value};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
struct Sample {
    id: u64,
    big: u64,
    amount: Decimal64<4>,
    wide: Decimal128<8>,
    posted_at: DateTime64<6>,
    nanos: DateTime64<9>,
    #[serde(with = "clickhouse::serde::uuid")]
    uid: Uuid,
    note: Option<String>,
    maybe_amount: Option<Decimal64<4>>,
    maybe_at: Option<DateTime64<3>>,
    tags: Vec<String>,
    amounts: Vec<Decimal64<4>>,
    sparse: Vec<Option<u64>>,
    matrix: Vec<Vec<i32>>,
    flag: bool,
}

const TABLE: &str = "CREATE TABLE samples (
    id UInt64,
    big UInt64,
    amount Decimal(18, 4),
    wide Decimal(38, 8),
    posted_at DateTime64(6, 'UTC'),
    nanos DateTime64(9, 'Europe/Amsterdam'),
    uid UUID,
    note Nullable(String),
    maybe_amount Nullable(Decimal(18, 4)),
    maybe_at Nullable(DateTime64(3, 'UTC')),
    tags Array(String),
    amounts Array(Decimal(18, 4)),
    sparse Array(Nullable(UInt64)),
    matrix Array(Array(Int32)),
    flag Bool
) ENGINE = MergeTree ORDER BY id";

fn samples() -> Vec<Sample> {
    vec![
        Sample {
            id: 1,
            big: u64::MAX,
            amount: "12.34".parse().unwrap(),
            wide: "-99999999999999999999.00000001".parse().unwrap(),
            posted_at: DateTime64::from_ticks(1_764_849_600_123_456),
            nanos: DateTime64::from_ticks(1_764_849_600_123_456_789),
            uid: Uuid::parse_str("0199f3a2-7c1e-7b3a-9f4d-2a6b8c0d1e2f").unwrap(),
            note: Some("naïve — ünïcödé, 'quotes' and \\ backslashes\n".into()),
            maybe_amount: Some("-0.0001".parse().unwrap()),
            maybe_at: Some(DateTime64::from_ticks(1_764_849_600_999)),
            tags: vec!["a".into(), String::new(), "c, d".into()],
            amounts: vec!["0.0001".parse().unwrap(), Decimal64::MAX, Decimal64::MIN],
            sparse: vec![Some(u64::MAX), None, Some(0)],
            matrix: vec![vec![1, -2], vec![], vec![i32::MIN, i32::MAX]],
            flag: true,
        },
        Sample {
            id: 2,
            big: 0,
            amount: Decimal64::MIN,
            wide: Decimal128::from_scaled(i128::from(i64::MAX) * 1_000_000).unwrap(),
            // One microsecond before the epoch, and the first nanosecond after it.
            posted_at: DateTime64::from_ticks(-1),
            nanos: DateTime64::from_ticks(1),
            uid: Uuid::nil(),
            note: None,
            maybe_amount: None,
            maybe_at: None,
            tags: vec![],
            amounts: vec![],
            sparse: vec![],
            matrix: vec![],
            flag: false,
        },
        Sample {
            id: 3,
            big: 9_007_199_254_740_993, // 2^53 + 1, which a float can't hold
            amount: Decimal64::MAX,
            wide: "12345678901234567890123456789.12345678".parse().unwrap(),
            posted_at: DateTime64::from_ticks(4_102_444_799_999_999),
            nanos: DateTime64::from_ticks(4_102_444_799_999_999_999),
            uid: Uuid::max(),
            note: Some(String::new()),
            maybe_amount: Some(Decimal64::ZERO),
            maybe_at: Some(DateTime64::from_ticks(0)),
            tags: vec!["only".into()],
            amounts: vec![Decimal64::ZERO],
            sparse: vec![None],
            matrix: vec![vec![0]],
            flag: true,
        },
    ]
}

#[tokio::test]
async fn rows_come_back_exactly_as_they_went_in() {
    let scratch = Scratch::new("types").await;
    let db = scratch.db.clone();
    db.execute(TABLE).await.unwrap();

    let written = samples();
    let report = db.insert::<Sample>("samples").send(&written).await.unwrap();
    assert_eq!(report.rows, 3);
    assert!(report.bytes > 0);

    let read: Vec<Sample> = db
        .query("SELECT * FROM samples ORDER BY id")
        .all()
        .await
        .unwrap();
    assert_eq!(read, written);

    // The same through the buffer and the stream.
    db.execute("TRUNCATE TABLE samples").await.unwrap();
    let buffer = db.insert_buffer::<Sample>("samples").build().unwrap();
    buffer.write_all(written.clone()).await.unwrap();
    buffer.close().await.unwrap();

    let mut stream = db
        .table("samples")
        .order_by("id")
        .stream::<Sample>()
        .unwrap();
    let mut streamed = Vec::new();
    while let Some(sample) = stream.try_next().await.unwrap() {
        streamed.push(sample);
    }
    assert_eq!(streamed, written);

    scratch.drop().await;
}

#[tokio::test]
async fn the_server_sees_the_values_the_client_sent() {
    let scratch = Scratch::new("serverside").await;
    let db = scratch.db.clone();
    db.execute(TABLE).await.unwrap();
    db.insert::<Sample>("samples")
        .send(&samples())
        .await
        .unwrap();

    // The server's own rendering of the first row.
    let rendered: (String, String, String, String, String, String, String) = db
        .query(
            "SELECT toString(big), toString(amount), toString(wide), toString(posted_at), \
             toString(toTimeZone(nanos, 'UTC')), toString(uid), toString(amounts) \
             FROM samples WHERE id = 1",
        )
        .one()
        .await
        .unwrap();
    assert_eq!(
        rendered,
        (
            "18446744073709551615".to_owned(),
            "12.34".to_owned(),
            "-99999999999999999999.00000001".to_owned(),
            "2025-12-04 12:00:00.123456".to_owned(),
            "2025-12-04 12:00:00.123456789".to_owned(),
            "0199f3a2-7c1e-7b3a-9f4d-2a6b8c0d1e2f".to_owned(),
            "[0.0001,99999999999999.9999,-99999999999999.9999]".to_owned(),
        )
    );

    // The scaled integers and tick counts the server holds are the ones the client sent.
    let stored: (i64, i64, i64, bool) = db
        .query(
            "SELECT toInt64(amount * 10000), toUnixTimestamp64Micro(posted_at), toUnixTimestamp64Nano(nanos), \
             amount = toDecimal64('12.3400', 4) FROM samples WHERE id = 1",
        )
        .one()
        .await
        .unwrap();
    assert_eq!(
        stored,
        (
            123_400,
            1_764_849_600_123_456,
            1_764_849_600_123_456_789,
            true
        )
    );

    let types: (String, String, String) = db
        .query(
            "SELECT toTypeName(amount), toTypeName(wide), toTypeName(nanos) FROM samples LIMIT 1",
        )
        .one()
        .await
        .unwrap();
    assert_eq!(
        types,
        (
            "Decimal(18, 4)".to_owned(),
            "Decimal(38, 8)".to_owned(),
            "DateTime64(9, 'Europe/Amsterdam')".to_owned()
        )
    );

    scratch.drop().await;
}

#[tokio::test]
async fn typed_parameters_keep_scale_range_and_precision() {
    let scratch = Scratch::new("typedparams").await;
    let db = scratch.db.clone();
    db.execute(TABLE).await.unwrap();
    let written = samples();
    db.insert::<Sample>("samples").send(&written).await.unwrap();

    #[derive(Debug, PartialEq, Row, Deserialize)]
    struct Echo {
        big: u64,
        amount: Decimal64<4>,
        wide: Decimal128<8>,
        posted_at: DateTime64<6>,
        nanos: DateTime64<9>,
        #[serde(with = "clickhouse::serde::uuid")]
        uid: Uuid,
        note: Option<String>,
        nothing: Option<String>,
        tags: Vec<String>,
        amounts: Vec<Decimal64<4>>,
        sparse: Vec<Option<u64>>,
    }

    let first = &written[0];
    let echo: Echo = db
        .query(
            "SELECT {big:UInt64} AS big, {amount:Decimal(18, 4)} AS amount, {wide:Decimal(38, 8)} AS wide, \
             {posted_at:DateTime64(6, 'UTC')} AS posted_at, {nanos:DateTime64(9, 'UTC')} AS nanos, {uid:UUID} AS uid, \
             {note:Nullable(String)} AS note, {nothing:Nullable(String)} AS nothing, {tags:Array(String)} AS tags, \
             {amounts:Array(Decimal(18, 4))} AS amounts, {sparse:Array(Nullable(UInt64))} AS sparse",
        )
        .param("big", first.big)
        .param("amount", first.amount)
        .param("wide", first.wide)
        .param("posted_at", first.posted_at)
        .param("nanos", first.nanos)
        .param("uid", first.uid)
        .param("note", first.note.clone())
        .param("nothing", None::<String>)
        .param("tags", first.tags.clone())
        .param("amounts", first.amounts.clone())
        .param("sparse", first.sparse.clone())
        .one()
        .await
        .unwrap();

    assert_eq!(
        echo,
        Echo {
            big: u64::MAX,
            amount: first.amount,
            wide: first.wide,
            posted_at: first.posted_at,
            nanos: first.nanos,
            uid: first.uid,
            note: first.note.clone(),
            nothing: None,
            tags: first.tags.clone(),
            amounts: first.amounts.clone(),
            sparse: first.sparse.clone(),
        }
    );

    // The builder binds the same values by their Rust types.
    let ids: Vec<u64> = db
        .table("samples")
        .select(["id"])
        .where_("big", Op::Eq, u64::MAX)
        .where_("amount", Op::Eq, first.amount)
        .where_("wide", Op::Eq, first.wide)
        .where_("posted_at", Op::Eq, first.posted_at)
        .where_("uid", Op::Eq, first.uid)
        .where_("flag", Op::Eq, true)
        .where_(
            "posted_at",
            Op::Ge,
            Value::typed("DateTime64(6, 'UTC')", "2025-12-04 12:00:00.123456"),
        )
        .all()
        .await
        .unwrap();
    assert_eq!(ids, vec![1]);

    let exact: Vec<u64> = db
        .table("samples")
        .select(["id"])
        .where_in("big", vec![9_007_199_254_740_993_u64, u64::MAX])
        .order_by("id")
        .all()
        .await
        .unwrap();
    assert_eq!(exact, vec![1, 3]);

    let before_epoch: u64 = db
        .table("samples")
        .where_("posted_at", Op::Lt, DateTime64::<6>::from_ticks(0))
        .where_null("note")
        .count()
        .await
        .unwrap();
    assert_eq!(before_epoch, 1);

    scratch.drop().await;
}

#[tokio::test]
async fn a_row_type_that_doesn_t_match_the_columns_is_refused() {
    let scratch = Scratch::new("mismatch").await;
    let db = scratch.db.clone();
    db.execute(
        "CREATE TABLE narrow (id UInt64, amount Decimal(18, 4)) ENGINE = MergeTree ORDER BY id",
    )
    .await
    .unwrap();

    #[derive(Row, Serialize, Deserialize)]
    struct Wrong {
        id: u64,
        // A `Decimal(18, 4)` is 64 bits wide, so 128 would corrupt the row.
        amount: Decimal128<4>,
    }

    let error = db
        .insert::<Wrong>("narrow")
        .send(&[Wrong {
            id: 1,
            amount: Decimal128::ZERO,
        }])
        .await
        .unwrap_err();
    let write = error.as_write().expect("a write error");
    assert!(write.is_known_failure(), "{error}");

    let stored: u64 = db
        .query("SELECT count() FROM narrow")
        .scalar()
        .await
        .unwrap();
    assert_eq!(stored, 0);

    #[derive(Row, Serialize, Deserialize)]
    struct Right {
        id: u64,
        amount: Decimal64<4>,
    }

    db.insert::<Right>("narrow")
        .send(&[Right {
            id: 1,
            amount: Decimal64::ZERO,
        }])
        .await
        .unwrap();

    // Reading is checked the same way, against the result's columns.
    let error = db
        .query("SELECT * FROM narrow")
        .all::<Wrong>()
        .await
        .err()
        .expect("a mismatch");
    assert_eq!(
        error.as_query().unwrap().kind,
        QueryErrorKind::Decode,
        "{error}"
    );

    scratch.drop().await;
}
