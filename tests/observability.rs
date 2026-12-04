//! What the crate reports about its work, and what it keeps out of the logs.
//!
//! This test has a binary of its own because it installs a `tracing` subscriber for its thread,
//! and other tests starting applications in the same process would change what gets recorded.

mod common;

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{manager, unique};
use laravel_rust_clickhouse::{Operation, QueryEvent, QueryObserver, Row};
use serde::Serialize;

/// Collects what an observer is told.
#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<QueryEvent>>>);

impl QueryObserver for Recorder {
    fn observe(&self, event: &QueryEvent) {
        self.0.lock().unwrap().push(event.clone());
    }
}

/// Collects formatted log lines.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Logs {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

#[tokio::test]
async fn timings_rows_and_bytes_are_reported_and_bound_values_never_are() {
    const SECRET_PARAM: &str = "iban-NL91ABNA0417164300";
    const SECRET_LITERAL: &str = "literal-4f1c9d";
    const SECRET_ROW: &str = "row-note-77aa01";
    const SECRET_PASSWORD: &str = "pw-b3c2d1e0";

    #[derive(Row, Serialize)]
    struct Note {
        id: u64,
        note: String,
    }

    // Everything this crate and the official client log, down to `trace`.
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(logs.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let database = unique("observed");
    let manager = manager();
    let recorder = Recorder::default();
    manager.observe(recorder.clone());

    let admin = manager.default_connection().unwrap();
    admin
        .query("CREATE DATABASE {database:Identifier}")
        .ident("database", &database)
        .execute()
        .await
        .unwrap();
    let db = admin.with_database(&database);
    db.execute("CREATE TABLE notes (id UInt64, note String) ENGINE = MergeTree ORDER BY id")
        .await
        .unwrap();

    db.insert::<Note>("notes")
        .send(&[
            Note {
                id: 1,
                note: SECRET_ROW.into(),
            },
            Note {
                id: 2,
                note: "plain".into(),
            },
        ])
        .await
        .unwrap();

    let matched: u64 = db
        .query(&format!(
            "SELECT count() FROM notes WHERE note = {{note:String}} OR note = '{SECRET_LITERAL}'"
        ))
        .param("note", SECRET_PARAM)
        .scalar()
        .await
        .unwrap();
    assert_eq!(matched, 0);

    let notes: Vec<(u64, String)> = db.table("notes").order_by("id").all().await.unwrap();
    assert_eq!(notes.len(), 2);

    // A failure is reported with its kind, and without the statement's values.
    let failed = db
        .with_credentials("default", SECRET_PASSWORD)
        .query("SELECT {value:String}")
        .param("value", SECRET_PARAM)
        .scalar::<String>()
        .await;
    assert!(failed.is_err());

    let events = recorder.0.lock().unwrap().clone();
    let insert = events
        .iter()
        .find(|event| event.operation == Operation::Write)
        .unwrap();
    assert_eq!((insert.rows, insert.attempts), (2, 1));
    assert_eq!(insert.bytes, (8 + 1 + 15) + (8 + 1 + 5));
    assert_eq!(insert.table.as_deref(), Some("notes"));
    assert!(insert.elapsed > Duration::ZERO && insert.error.is_none());
    assert_eq!(&*insert.database, database);

    let read = events
        .iter()
        .find(|event| event.operation == Operation::Read && event.rows == 2)
        .expect("the read of both notes");
    assert_eq!(read.statement, "SELECT");
    assert_eq!(read.table.as_deref(), Some("notes"));
    assert!(read.bytes > 0 && read.decoded_bytes > 0 && read.elapsed > Duration::ZERO);
    assert_eq!(read.query_id.len(), 32);

    assert!(
        events
            .iter()
            .any(|event| event.operation == Operation::Command && event.statement == "CREATE")
    );
    let failure = events
        .iter()
        .find(|event| event.error.is_some())
        .expect("the failed query");
    // The label is the server's exception code for a refused password.
    assert!(
        matches!(failure.error.as_deref(), Some("194" | "516")),
        "{:?}",
        failure.error
    );

    let metrics = db.metrics();
    assert_eq!(
        (metrics.writes, metrics.written_rows, metrics.errors),
        (1, 2, 1)
    );
    assert!(metrics.reads >= 3 && metrics.commands >= 2);
    assert!(metrics.read_time > Duration::ZERO && metrics.write_time > Duration::ZERO);

    admin
        .query("DROP DATABASE {database:Identifier} SYNC")
        .ident("database", &database)
        .execute()
        .await
        .unwrap();

    let logged = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    let observed = format!("{events:?} {db:?} {manager:?} {:?}", db.config());

    // The log lines are there, with the query text reduced to its shape.
    assert!(logged.contains("clickhouse read"), "{logged}");
    assert!(logged.contains("clickhouse write"), "{logged}");
    assert!(logged.contains("duration_ms"), "{logged}");
    assert!(
        logged.contains("SELECT count() FROM notes WHERE note = {note:String} OR note = ?"),
        "{logged}"
    );

    for secret in [SECRET_PARAM, SECRET_LITERAL, SECRET_ROW, SECRET_PASSWORD] {
        assert!(
            !logged.contains(secret),
            "`{secret}` reached the logs:\n{logged}"
        );
        assert!(
            !observed.contains(secret),
            "`{secret}` reached an event or a Debug output"
        );
    }
}
