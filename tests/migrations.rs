//! Versioned SQL migrations: ordering, records, reruns and failures.

mod common;

use common::Scratch;
use laravel_rust_clickhouse::{MigrationError, MigrationState, Migrations, QueryErrorKind};

laravel_rust_clickhouse::migrations!(fn embedded = "tests/fixtures/migrations");

#[tokio::test]
async fn embedded_migrations_run_once_and_rerunning_does_nothing() {
    let scratch = Scratch::new("migrate").await;
    let db = scratch.db.clone();

    let migrations = embedded();
    let names: Vec<&str> = migrations
        .iter()
        .map(|migration| migration.name())
        .collect();
    assert_eq!(
        names,
        [
            "2026_12_01_000000_create_readings",
            "2026_12_02_000000_add_unit_and_daily_totals"
        ]
    );

    let migrator = db.migrator(migrations);
    assert_eq!(migrator.pending().await.unwrap().len(), 2);

    let first = migrator.run().await.unwrap();
    assert_eq!(first.applied.len(), 2);
    assert_eq!(first.batch, Some(1));
    assert_eq!(first.already_applied, 0);
    assert_eq!(first.applied[0].statements, 1);
    assert_eq!(first.applied[1].statements, 2);

    // The MergeTree table has the ordering key, the partitioning and the TTL it was given.
    let (engine, sorting_key, partition_key, definition): (String, String, String, String) = db
        .query(
            "SELECT engine, sorting_key, partition_key, create_table_query FROM system.tables \
             WHERE database = currentDatabase() AND name = 'readings'",
        )
        .one()
        .await
        .unwrap();
    assert_eq!(engine, "MergeTree");
    assert_eq!(sorting_key, "sensor_id, recorded_at");
    assert_eq!(partition_key, "toYYYYMM(recorded_at)");
    assert!(
        definition.contains("TTL toDateTime(recorded_at) + toIntervalYear(2)"),
        "{definition}"
    );
    assert!(
        definition.contains("`unit` LowCardinality(String)"),
        "{definition}"
    );

    // Running again applies nothing and changes nothing.
    for _ in 0..3 {
        let again = migrator.run().await.unwrap();
        assert!(again.applied.is_empty());
        assert_eq!(again.batch, None);
        assert_eq!(again.already_applied, 2);
    }
    let recorded: u64 = db
        .query("SELECT count() FROM clickhouse_migrations")
        .scalar()
        .await
        .unwrap();
    assert_eq!(recorded, 2);

    let statuses = migrator.status().await.unwrap();
    assert!(
        statuses
            .iter()
            .all(|status| status.state == MigrationState::Applied { batch: 1 })
    );
    assert!(migrator.pending().await.unwrap().is_empty());

    scratch.drop().await;
}

#[tokio::test]
async fn a_later_migration_gets_the_next_batch() {
    let scratch = Scratch::new("batches").await;
    let db = scratch.db.clone();

    db.migrator(embedded()).run().await.unwrap();

    let extended = embedded().add(
        "2026_12_03_000000_add_quality",
        "ALTER TABLE readings ADD COLUMN IF NOT EXISTS quality UInt8 DEFAULT 100",
    );
    let report = db.migrator(extended.clone()).run().await.unwrap();
    assert_eq!(report.applied.len(), 1);
    assert_eq!(report.applied[0].name, "2026_12_03_000000_add_quality");
    assert_eq!(report.batch, Some(2));
    assert_eq!(report.already_applied, 2);

    let batches: Vec<(String, u32)> = db
        .query("SELECT migration, batch FROM clickhouse_migrations ORDER BY migration")
        .all()
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(|(_, batch)| *batch).collect::<Vec<_>>(),
        [1, 1, 2]
    );

    // A migration that's recorded but no longer in the set is reported, not rerun or removed.
    let statuses = db.migrator(embedded()).status().await.unwrap();
    assert_eq!(statuses.len(), 3);
    assert_eq!(statuses[2].state, MigrationState::Missing { batch: 2 });
    assert!(
        db.migrator(embedded())
            .run()
            .await
            .unwrap()
            .applied
            .is_empty()
    );

    scratch.drop().await;
}

#[tokio::test]
async fn an_applied_migration_that_was_edited_stops_the_run() {
    let scratch = Scratch::new("edited").await;
    let db = scratch.db.clone();

    let original = Migrations::new().add(
        "2026_01_01_000000_create_a",
        "CREATE TABLE IF NOT EXISTS a (x UInt8) ENGINE = Memory",
    );
    db.migrator(original).run().await.unwrap();

    let edited = Migrations::new()
        .add(
            "2026_01_01_000000_create_a",
            "CREATE TABLE IF NOT EXISTS a (x UInt16) ENGINE = Memory",
        )
        .add(
            "2026_01_02_000000_create_b",
            "CREATE TABLE IF NOT EXISTS b (x UInt8) ENGINE = Memory",
        );
    let migrator = db.migrator(edited);

    let error = migrator.run().await.unwrap_err();
    assert!(
        matches!(error.as_migration(), Some(MigrationError::Modified { migration, .. }) if migration == "2026_01_01_000000_create_a"),
        "{error}"
    );

    // Nothing after it ran.
    let created: u64 = db
        .query(
            "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'b'",
        )
        .scalar()
        .await
        .unwrap();
    assert_eq!(created, 0);

    let statuses = migrator.status().await.unwrap();
    assert_eq!(statuses[0].state, MigrationState::Modified { batch: 1 });
    assert_eq!(statuses[1].state, MigrationState::Pending);

    scratch.drop().await;
}

#[tokio::test]
async fn a_migration_that_fails_partway_isn_t_recorded_and_reruns_from_its_start() {
    let scratch = Scratch::new("partway").await;
    let db = scratch.db.clone();

    let broken = Migrations::new()
        .add(
            "2026_01_01_000000_first",
            "CREATE TABLE IF NOT EXISTS first (x UInt8) ENGINE = Memory",
        )
        .add(
            "2026_01_02_000000_second",
            "CREATE TABLE IF NOT EXISTS second (x UInt8) ENGINE = Memory;
             ALTER TABLE no_such_table ADD COLUMN y UInt8;
             CREATE TABLE IF NOT EXISTS third (x UInt8) ENGINE = Memory;",
        );

    let error = db.migrator(broken).run().await.unwrap_err();
    match error.as_migration() {
        Some(MigrationError::Statement {
            migration,
            statement,
            statements,
            source,
        }) => {
            assert_eq!(migration, "2026_01_02_000000_second");
            assert_eq!((*statement, *statements), (2, 3));
            assert_eq!(
                (source.kind, source.code),
                (QueryErrorKind::Server, Some(60))
            );
        }
        other => panic!("expected a statement failure, got {other:?}"),
    }

    // The first migration is recorded. The failed one isn't, though its first statement ran.
    let recorded: Vec<String> = db
        .query("SELECT migration FROM clickhouse_migrations")
        .all()
        .await
        .unwrap();
    assert_eq!(recorded, ["2026_01_01_000000_first"]);
    let tables: Vec<String> = db
        .query("SELECT name FROM system.tables WHERE database = currentDatabase() AND name IN ('second', 'third') ORDER BY name")
        .all()
        .await
        .unwrap();
    assert_eq!(tables, ["second"]);

    // With the file fixed, the run starts it again from its first statement, which is safe
    // because the statements are written to run twice.
    let fixed = Migrations::new()
        .add(
            "2026_01_01_000000_first",
            "CREATE TABLE IF NOT EXISTS first (x UInt8) ENGINE = Memory",
        )
        .add(
            "2026_01_02_000000_second",
            "CREATE TABLE IF NOT EXISTS second (x UInt8) ENGINE = Memory;
             ALTER TABLE second ADD COLUMN IF NOT EXISTS y UInt8;
             CREATE TABLE IF NOT EXISTS third (x UInt8) ENGINE = Memory;",
        );
    let report = db.migrator(fixed.clone()).run().await.unwrap();
    assert_eq!(report.applied.len(), 1);
    assert_eq!(report.applied[0].statements, 3);
    assert_eq!(report.batch, Some(2));
    assert!(db.migrator(fixed).run().await.unwrap().applied.is_empty());

    scratch.drop().await;
}

#[tokio::test]
async fn the_database_and_the_records_table_are_created_on_request() {
    let manager = common::manager();
    let name = common::unique("fresh");
    let db = manager.default_connection().unwrap().with_database(&name);

    let migrations = Migrations::new().add(
        "2026_01_01_000000_create_a",
        "CREATE TABLE IF NOT EXISTS a (x UInt8) ENGINE = Memory",
    );

    // Without the database, even the records table can't be created.
    let error = db.migrator(migrations.clone()).run().await.unwrap_err();
    assert!(
        matches!(
            error.as_migration(),
            Some(MigrationError::Repository {
                action: "created",
                ..
            })
        ),
        "{error}"
    );

    let report = db
        .migrator(migrations.clone())
        .create_database(true)
        .table("schema_history")
        .run()
        .await
        .unwrap();
    assert_eq!(report.applied.len(), 1);
    let recorded: u64 = db
        .query("SELECT count() FROM schema_history")
        .scalar()
        .await
        .unwrap();
    assert_eq!(recorded, 1);

    let duplicate = db
        .migrator(Migrations::new().add("a", "SELECT 1").add("a", "SELECT 2"))
        .run()
        .await
        .unwrap_err();
    assert!(
        matches!(duplicate.as_migration(), Some(MigrationError::Duplicate(_))),
        "{duplicate}"
    );

    manager
        .default_connection()
        .unwrap()
        .query("DROP DATABASE IF EXISTS {database:Identifier} SYNC")
        .ident("database", &name)
        .execute()
        .await
        .unwrap();
}

#[tokio::test]
async fn an_insert_sees_a_column_a_migration_just_added() {
    use laravel_rust_clickhouse::Row;
    use serde::Serialize;

    #[derive(Row, Serialize)]
    struct Before {
        x: u8,
    }

    #[derive(Row, Serialize)]
    struct After {
        x: u8,
        y: u16,
    }

    let scratch = Scratch::new("schema").await;
    let db = scratch.db.clone();

    let v1 = Migrations::new().add(
        "1_create",
        "CREATE TABLE IF NOT EXISTS t (x UInt8) ENGINE = MergeTree ORDER BY x",
    );
    db.migrator(v1.clone()).run().await.unwrap();
    // This insert reads and caches the table's columns.
    db.insert::<Before>("t")
        .send(&[Before { x: 1 }])
        .await
        .unwrap();

    let v2 = v1.add("2_add_y", "ALTER TABLE t ADD COLUMN IF NOT EXISTS y UInt16");
    db.migrator(v2).run().await.unwrap();
    // The migrator dropped the cached columns, so the new one is known.
    db.insert::<After>("t")
        .send(&[After { x: 2, y: 500 }])
        .await
        .unwrap();

    let total: u64 = db.query("SELECT sum(y) FROM t").scalar().await.unwrap();
    assert_eq!(total, 500);

    scratch.drop().await;
}
