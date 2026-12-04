//! A minimal Laravel application on ClickHouse: a ledger of immutable entries.

pub mod app;
pub mod console;
pub mod ledger;

pub use app::configure;
