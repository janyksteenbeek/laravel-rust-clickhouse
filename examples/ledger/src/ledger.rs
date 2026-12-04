//! The Ledger domain: its rows and its queries.
//!
//! These types belong to the application. `laravel-rust-clickhouse` knows nothing about
//! ledgers: it's given row types that derive `Row`, and SQL.

use laravel_rust_clickhouse::types::{DateTime64, Decimal64, Decimal128};
use laravel_rust_clickhouse::{Connection, Op, Result, Row, RowStream};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// An amount of money: `Decimal(18, 4)`, exact to a hundredth of a cent.
pub type Amount = Decimal64<4>;

/// A sum of amounts: `Decimal(38, 4)`, which is what ClickHouse's `sum` returns for them.
pub type Balance = Decimal128<4>;

/// When an entry was posted: `DateTime64(6, 'UTC')`, exact to the microsecond.
pub type PostedAt = DateTime64<6>;

/// One posting to an account, as the `ledger_entries` table stores it.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
#[clickhouse(crate = "laravel_rust_clickhouse::clickhouse")]
pub struct LedgerEntry {
    pub tenant_id: u64,
    pub account_id: u64,
    #[serde(with = "laravel_rust_clickhouse::clickhouse::serde::uuid")]
    pub entry_id: Uuid,
    pub posted_at: PostedAt,
    pub amount: Amount,
    pub currency: String,
    /// Empty when the entry has no memo.
    pub memo: String,
    /// The entry this one reverses, if it's a reversal.
    #[serde(with = "laravel_rust_clickhouse::clickhouse::serde::uuid::option")]
    pub reversal_of: Option<Uuid>,
    pub tags: Vec<String>,
}

/// An account's totals and its most recent entry.
#[derive(Debug, Clone, PartialEq, Row, Deserialize)]
#[clickhouse(crate = "laravel_rust_clickhouse::clickhouse")]
pub struct AccountSummary {
    pub account_id: u64,
    pub entries: u64,
    pub balance: Balance,
    pub last_amount: Amount,
    pub last_posted_at: PostedAt,
}

/// A line of an account statement: an entry and the balance after it.
#[derive(Debug, Clone, PartialEq, Row, Deserialize)]
#[clickhouse(crate = "laravel_rust_clickhouse::clickhouse")]
pub struct StatementLine {
    pub posted_at: PostedAt,
    #[serde(with = "laravel_rust_clickhouse::clickhouse::serde::uuid")]
    pub entry_id: Uuid,
    pub amount: Amount,
    pub running_balance: Balance,
    pub memo: String,
    #[serde(with = "laravel_rust_clickhouse::clickhouse::serde::uuid::option")]
    pub reversal_of: Option<Uuid>,
}

/// Every account of a tenant, with its balance and its latest entry.
///
/// `argMax(amount, posted_at)` is the amount of the row with the greatest `posted_at`: the
/// latest entry, found in the same pass that counts and sums the account.
pub async fn account_summaries(
    connection: &Connection,
    tenant_id: u64,
) -> Result<Vec<AccountSummary>> {
    connection
        .query(
            "SELECT
                 account_id,
                 count() AS entries,
                 sum(amount) AS balance,
                 argMax(amount, posted_at) AS last_amount,
                 max(posted_at) AS last_posted_at
             FROM ledger_entries
             WHERE tenant_id = {tenant:UInt64}
             GROUP BY account_id
             ORDER BY account_id",
        )
        .param("tenant", tenant_id)
        .all()
        .await
}

/// An account's entries in posting order, each with the balance after it, as a stream.
///
/// The running balance is a window function: the sum of every amount up to and including the
/// current row. The rows are decoded as they arrive, so a statement of any length takes the
/// memory of one line.
pub fn statement(
    connection: &Connection,
    tenant_id: u64,
    account_id: u64,
) -> Result<RowStream<StatementLine>> {
    connection
        .query(
            "SELECT
                 posted_at,
                 entry_id,
                 amount,
                 sum(amount) OVER (
                     PARTITION BY account_id
                     ORDER BY posted_at, entry_id
                     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                 ) AS running_balance,
                 memo,
                 reversal_of
             FROM ledger_entries
             WHERE tenant_id = {tenant:UInt64} AND account_id = {account:UInt64}
             ORDER BY posted_at, entry_id",
        )
        .param("tenant", tenant_id)
        .param("account", account_id)
        .stream()
}

/// How many of a tenant's entries are at least `minimum`, with the fluent builder.
///
/// `tenant_id` leads the table's ordering key, so it goes in `PREWHERE`: ClickHouse narrows the
/// range on that one small column before it reads any other.
pub async fn count_large_entries(
    connection: &Connection,
    tenant_id: u64,
    minimum: Amount,
) -> Result<u64> {
    connection
        .table("ledger_entries")
        .prewhere("tenant_id", Op::Eq, tenant_id)
        .where_("amount", Op::Ge, minimum)
        .where_in("currency", vec!["EUR".to_owned(), "USD".to_owned()])
        .count()
        .await
}

/// Deterministic sample entries: `count` postings spread over `accounts` accounts, one second
/// apart, starting at `first_posted_at`. Every fiftieth entry reverses the one before it.
pub fn sample_entries(
    tenant_id: u64,
    accounts: u64,
    count: u64,
    first_posted_at: PostedAt,
) -> impl Iterator<Item = LedgerEntry> {
    let mut state = 0x2545_F491_4F6C_DD1D_u64 ^ tenant_id;
    let mut previous: Option<(Uuid, Amount)> = None;

    (0..count).map(move |index| {
        // A small xorshift generator, so every run posts the same amounts.
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;

        // Amounts between -10000.0000 and 9999.9900.
        let cents = i64::try_from(state % 2_000_000).unwrap_or(0) - 1_000_000;
        let mut amount = Amount::from_scaled(cents * 100).unwrap_or(Amount::ZERO);
        let mut memo = if index % 3 == 0 {
            format!("invoice {index}")
        } else {
            String::new()
        };
        let mut reversal_of = None;
        if index % 50 == 49
            && let Some((reversed, reversed_amount)) = previous
        {
            amount = Amount::ZERO
                .checked_sub(reversed_amount)
                .unwrap_or(Amount::ZERO);
            memo = "reversal".to_owned();
            reversal_of = Some(reversed);
        }

        let ticks = first_posted_at.ticks()
            + i64::try_from(index).unwrap_or(0) * PostedAt::TICKS_PER_SECOND;
        let entry_id = Uuid::new_v4();
        previous = Some((entry_id, amount));

        LedgerEntry {
            tenant_id,
            // A reversal posts to the account of the entry it reverses.
            account_id: 1
                + (if reversal_of.is_some() {
                    index - 1
                } else {
                    index
                }) % accounts,
            entry_id,
            posted_at: PostedAt::from_ticks(ticks),
            amount,
            currency: if index % 5 == 0 { "USD" } else { "EUR" }.to_owned(),
            memo,
            reversal_of,
            tags: vec![
                if amount < Amount::ZERO {
                    "debit"
                } else {
                    "credit"
                }
                .to_owned(),
            ],
        }
    })
}
