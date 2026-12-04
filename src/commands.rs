//! The `clickhouse:migrate` and `clickhouse:migrate:status` console commands.

use laravel::console::{Console, clap};
use laravel::container::Inject;

use crate::connection::ClickHouseManager;
use crate::migrate::{MigrationState, Migrator};
use crate::provider::RegisteredMigrations;

/// Run the ClickHouse migrations that haven't run yet.
#[derive(clap::Parser)]
#[command(name = "clickhouse:migrate")]
pub struct Migrate {
    /// The connection to migrate. Defaults to the default connection.
    #[arg(long)]
    connection: Option<String>,
    /// Run in production without asking.
    #[arg(long)]
    force: bool,
    /// Create the connection's database first when it doesn't exist.
    #[arg(long)]
    create_database: bool,
}

#[laravel::console::command]
impl Migrate {
    async fn handle(
        self,
        console: &mut Console,
        manager: Inject<ClickHouseManager>,
        registered: Inject<RegisteredMigrations>,
    ) -> laravel::Result<()> {
        if laravel::config().app.env.is_production()
            && !self.force
            && !console
                .confirm("Are you sure you want to run this command?")
                .default(false)
                .await?
        {
            console.warn("Nothing was migrated.");
            return Ok(());
        }

        let migrator = migrator(&manager, &registered, self.connection.as_deref())?
            .create_database(self.create_database);
        if migrator.migrations().is_empty() {
            console.info("No ClickHouse migrations are registered.");
            return Ok(());
        }

        let report = migrator.run().await?;
        if report.applied.is_empty() {
            console.info("Nothing to migrate.");
            return Ok(());
        }
        for migration in &report.applied {
            console.step(format!(
                "{} ({} statements, {:.0?})",
                migration.name, migration.statements, migration.elapsed
            ));
        }
        console.success(format!(
            "Applied {} ClickHouse migrations.",
            report.applied.len()
        ));

        Ok(())
    }
}

/// Show which ClickHouse migrations have run.
#[derive(clap::Parser)]
#[command(name = "clickhouse:migrate:status")]
pub struct MigrateStatus {
    /// The connection to inspect. Defaults to the default connection.
    #[arg(long)]
    connection: Option<String>,
}

#[laravel::console::command]
impl MigrateStatus {
    async fn handle(
        self,
        console: &mut Console,
        manager: Inject<ClickHouseManager>,
        registered: Inject<RegisteredMigrations>,
    ) -> laravel::Result<()> {
        let statuses = migrator(&manager, &registered, self.connection.as_deref())?
            .status()
            .await?;
        if statuses.is_empty() {
            console.info("No ClickHouse migrations are registered.");
            return Ok(());
        }

        let rows: Vec<[String; 3]> = statuses
            .into_iter()
            .map(|status| {
                let (state, batch) = match status.state {
                    MigrationState::Applied { batch } => ("Ran", Some(batch)),
                    MigrationState::Pending => ("Pending", None),
                    MigrationState::Modified { batch } => ("Modified", Some(batch)),
                    MigrationState::Missing { batch } => ("Missing", Some(batch)),
                };
                [
                    status.name,
                    state.to_owned(),
                    batch.map_or_else(String::new, |batch| batch.to_string()),
                ]
            })
            .collect();
        console.table(["Migration", "Status", "Batch"], rows);

        Ok(())
    }
}

/// The migrator for a connection, with the migrations the application registered for it.
fn migrator(
    manager: &ClickHouseManager,
    registered: &RegisteredMigrations,
    connection: Option<&str>,
) -> crate::Result<Migrator> {
    let name = connection.unwrap_or_else(|| manager.default_name());
    let connection = manager.connection(name)?;

    Ok(connection.migrator(registered.for_connection(name, manager.default_name())))
}
