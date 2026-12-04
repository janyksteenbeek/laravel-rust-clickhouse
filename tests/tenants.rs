//! Tenant isolation under concurrency: a handle is bound to its database and user for good.

mod common;

use std::sync::Arc;

use common::{manager, unique};
use laravel_rust_clickhouse::{Connection, QueryErrorKind, Row};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
struct Entry {
    tenant: String,
    task: u32,
    sequence: u32,
}

struct Tenant {
    name: String,
    database: String,
    user: String,
    password: String,
}

const TENANTS: usize = 6;
const TASKS: u32 = 48;
const ROUNDS: u32 = 8;

async fn create_tenants(admin: &Connection) -> Vec<Tenant> {
    let run = unique("tenants");
    let mut tenants = Vec::new();

    for index in 0..TENANTS {
        let tenant = Tenant {
            name: format!("tenant-{index}"),
            database: format!("{run}_{index}"),
            user: format!("{run}_user_{index}"),
            password: format!("pw-{}-{index}", uuid::Uuid::new_v4().simple()),
        };

        admin
            .query("CREATE DATABASE {database:Identifier}")
            .ident("database", &tenant.database)
            .execute()
            .await
            .unwrap();
        admin
            .with_database(&tenant.database)
            .execute(
                "CREATE TABLE entries (tenant String, task UInt32, sequence UInt32) \
                 ENGINE = MergeTree ORDER BY (task, sequence)",
            )
            .await
            .unwrap();
        // `CREATE USER` takes no parameters, so the password is written as a literal. It's
        // generated above from hex digits and dashes only.
        admin
            .execute(&format!(
                "CREATE USER `{}` IDENTIFIED WITH sha256_password BY '{}'",
                tenant.user, tenant.password
            ))
            .await
            .unwrap();
        admin
            .execute(&format!(
                "GRANT SELECT, INSERT ON `{}`.* TO `{}`",
                tenant.database, tenant.user
            ))
            .await
            .unwrap();

        tenants.push(tenant);
    }

    tenants
}

async fn drop_tenants(admin: &Connection, tenants: &[Tenant]) {
    for tenant in tenants {
        admin
            .query("DROP DATABASE IF EXISTS {database:Identifier} SYNC")
            .ident("database", &tenant.database)
            .execute()
            .await
            .unwrap();
        admin
            .execute(&format!("DROP USER IF EXISTS `{}`", tenant.user))
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_requests_never_see_another_tenant() {
    let manager = manager();
    let shared = manager.default_connection().unwrap();
    let tenants = Arc::new(create_tenants(&shared).await);

    let mut tasks = Vec::new();
    for task in 0..TASKS {
        let shared = shared.clone();
        let tenants = Arc::clone(&tenants);

        tasks.push(tokio::spawn(async move {
            for round in 0..ROUNDS {
                // Every round is a "request" for a different tenant, on the same shared handle.
                let tenant = &tenants[((task + round) as usize) % TENANTS];
                let connection = shared
                    .with_database(&tenant.database)
                    .with_credentials(&tenant.user, tenant.password.as_str());

                connection
                    .insert::<Entry>("entries")
                    .send(&[Entry {
                        tenant: tenant.name.clone(),
                        task,
                        sequence: round,
                    }])
                    .await
                    .unwrap();
                tokio::task::yield_now().await;

                let (database, user): (String, String) = connection
                    .query("SELECT currentDatabase(), currentUser()")
                    .one()
                    .await
                    .unwrap();
                assert_eq!(database, tenant.database);
                assert_eq!(user, tenant.user);

                // An unqualified table name resolves in this tenant's database only.
                let owners: Vec<String> = connection
                    .query("SELECT DISTINCT tenant FROM entries")
                    .all()
                    .await
                    .unwrap();
                assert_eq!(
                    owners,
                    vec![tenant.name.clone()],
                    "task {task} round {round}"
                );

                assert_eq!(connection.database(), tenant.database);
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    // The shared handle is what it was before any request derived from it.
    assert_eq!(shared.database(), "default");
    let (database, user): (String, String) = shared
        .query("SELECT currentDatabase(), currentUser()")
        .one()
        .await
        .unwrap();
    assert_eq!((database.as_str(), user.as_str()), ("default", "default"));

    // Every row landed in its own tenant's table, and nowhere else.
    let mut total = 0;
    for tenant in tenants.iter() {
        let (rows, foreign): (u64, u64) = shared
            .with_database(&tenant.database)
            .query("SELECT count(), countIf(tenant != {tenant:String}) FROM entries")
            .param("tenant", tenant.name.as_str())
            .one()
            .await
            .unwrap();
        assert_eq!(
            foreign, 0,
            "{} holds another tenant's rows",
            tenant.database
        );
        total += rows;
    }
    assert_eq!(total, u64::from(TASKS * ROUNDS));

    drop_tenants(&shared, &tenants).await;
}

#[tokio::test]
async fn a_tenant_s_credentials_can_t_reach_another_tenant() {
    let manager = manager();
    let shared = manager.default_connection().unwrap();
    let tenants = create_tenants(&shared).await;
    let (first, second) = (&tenants[0], &tenants[1]);

    let connection = shared
        .with_database(&first.database)
        .with_credentials(&first.user, first.password.as_str());
    connection.ping().await.unwrap();

    // Naming the other tenant's database outright is refused by the server.
    let error = connection
        .query("SELECT count() FROM {database:Identifier}.entries")
        .ident("database", &second.database)
        .scalar::<u64>()
        .await
        .unwrap_err();
    let query = error.as_query().unwrap();
    assert_eq!(
        (query.kind, query.code),
        (QueryErrorKind::Server, Some(497)),
        "{error}"
    );

    // So is pointing the handle at it: the user travels with the handle.
    let error = connection
        .with_database(&second.database)
        .query("SELECT count() FROM entries")
        .scalar::<u64>()
        .await
        .unwrap_err();
    assert_eq!(error.as_query().unwrap().code, Some(497), "{error}");

    // A wrong password is an authentication failure, and the password isn't in the error.
    let error = shared
        .with_database(&first.database)
        .with_credentials(&first.user, "not-the-password-4f1c")
        .ping()
        .await
        .unwrap_err();
    assert_eq!(error.as_query().unwrap().code, Some(516), "{error}");
    assert!(!format!("{error} {error:?}").contains("not-the-password-4f1c"));

    // Deriving a handle never changes the one it came from.
    let narrowed = connection.with_setting("max_result_rows", "1").unwrap();
    assert!(connection.config().settings.is_empty());
    assert_eq!(narrowed.config().settings.len(), 1);
    assert!(connection.with_setting("param_x", "1").is_err());
    assert!(!format!("{connection:?} {:?}", connection.config()).contains(&first.password));

    drop_tenants(&shared, &tenants).await;
}
