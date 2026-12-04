//! A small fluent `SELECT`, for the queries that are a table, some conditions and an order.
//!
//! The builder keeps names and values apart by type:
//!
//! - A string in a column position is always an **identifier**. `"posted_at"` becomes
//!   `` `posted_at` `` and `"e.amount"` becomes `` `e`.`amount` ``, so it can't be read as SQL.
//! - A value is always **bound**. It leaves the SQL as a `{name:Type}` placeholder and travels
//!   beside it, so it can't be read as SQL either, and it never appears in a log line.
//! - An expression is neither, so it has to be marked: [`raw`] wraps SQL you wrote yourself.
//!
//! Anything the builder doesn't cover, such as joins, window functions and CTEs, is written as
//! SQL with [`Connection::query`].

use std::fmt;
use std::time::Duration;

use clickhouse::{RowOwned, RowRead};
use serde::Serialize;

use crate::connection::Connection;
use crate::error::{Error, Result};
use crate::query::{Query, RowStream};
use crate::sql;
use crate::types::{DateTime64, Decimal64, Decimal128};

/// SQL written by the developer, used as it is. Build one with [`raw`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Raw(String);

/// Marks SQL as an expression to use as written, such as `raw("count() AS entries")`.
///
/// Never build it from input: bind values with a `{name:Type}` placeholder and
/// [`Select::param`].
pub fn raw(sql: impl Into<String>) -> Raw {
    Raw(sql.into())
}

/// Something that can stand where a column does: a name, which is quoted, or [`raw`] SQL.
pub trait IntoExpr {
    /// The SQL for the expression.
    ///
    /// # Errors
    ///
    /// Fails when a name is empty or contains a control character.
    fn into_expr(self) -> Result<String>;
}

impl IntoExpr for &str {
    fn into_expr(self) -> Result<String> {
        sql::path(self)
    }
}

impl IntoExpr for String {
    fn into_expr(self) -> Result<String> {
        sql::path(&self)
    }
}

impl IntoExpr for &String {
    fn into_expr(self) -> Result<String> {
        sql::path(self)
    }
}

impl IntoExpr for Raw {
    fn into_expr(self) -> Result<String> {
        Ok(self.0)
    }
}

/// A Rust type with one ClickHouse type it's bound as.
pub trait SqlTyped {
    /// The ClickHouse type, such as `UInt64` or `Array(String)`.
    fn sql_type() -> String;
}

macro_rules! sql_typed {
    ($($ty:ty => $name:literal),* $(,)?) => {$(
        impl SqlTyped for $ty {
            fn sql_type() -> String {
                $name.to_owned()
            }
        }
    )*};
}

sql_typed! {
    bool => "Bool",
    u8 => "UInt8", u16 => "UInt16", u32 => "UInt32", u64 => "UInt64", u128 => "UInt128",
    i8 => "Int8", i16 => "Int16", i32 => "Int32", i64 => "Int64", i128 => "Int128",
    f32 => "Float32", f64 => "Float64",
    String => "String",
    uuid::Uuid => "UUID",
}

impl<T: SqlTyped> SqlTyped for Option<T> {
    fn sql_type() -> String {
        format!("Nullable({})", T::sql_type())
    }
}

impl<T: SqlTyped> SqlTyped for Vec<T> {
    fn sql_type() -> String {
        format!("Array({})", T::sql_type())
    }
}

impl<const SCALE: u32> SqlTyped for Decimal64<SCALE> {
    fn sql_type() -> String {
        Self::sql_type()
    }
}

impl<const SCALE: u32> SqlTyped for Decimal128<SCALE> {
    fn sql_type() -> String {
        Self::sql_type()
    }
}

impl<const PRECISION: u32> SqlTyped for DateTime64<PRECISION> {
    fn sql_type() -> String {
        Self::sql_type()
    }
}

type Bind = Box<dyn FnOnce(Query, &str) -> Query + Send>;

/// A value to bind, with the ClickHouse type the server reads it as.
pub struct Value {
    sql_type: String,
    bind: Bind,
}

impl Value {
    /// A value read as an explicit ClickHouse type, for when the Rust type alone doesn't say:
    /// `Value::typed("Date", "2026-12-04")` or `Value::typed("LowCardinality(String)", "EUR")`.
    #[must_use]
    pub fn typed(sql_type: impl Into<String>, value: impl Serialize + Send + 'static) -> Self {
        Self {
            sql_type: sql_type.into(),
            bind: Box::new(move |query, name| query.param(name, value)),
        }
    }
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The value itself is deliberately not shown.
        f.debug_struct("Value")
            .field("sql_type", &self.sql_type)
            .finish_non_exhaustive()
    }
}

/// Something that can be bound as a value.
pub trait IntoValue {
    /// The value with its ClickHouse type.
    fn into_value(self) -> Value;
}

impl<T> IntoValue for T
where
    T: SqlTyped + Serialize + Send + 'static,
{
    fn into_value(self) -> Value {
        Value::typed(T::sql_type(), self)
    }
}

impl IntoValue for &str {
    fn into_value(self) -> Value {
        Value::typed("String", self.to_owned())
    }
}

impl IntoValue for Value {
    fn into_value(self) -> Value {
        self
    }
}

/// Checks a type before it's written into a `{name:Type}` placeholder.
fn check_type(sql_type: &str) -> Result<()> {
    let unsafe_character =
        |character: char| matches!(character, '{' | '}' | ';' | '\\') || character.is_control();
    if sql_type.trim().is_empty()
        || sql_type.contains(unsafe_character)
        || sql_type.contains("--")
        || sql_type.contains("/*")
    {
        return Err(Error::statement(format!(
            "`{sql_type}` isn't a ClickHouse type"
        )));
    }

    Ok(())
}

/// A comparison between a column and a bound value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Op {
    /// `=`
    Eq,
    /// `!=`
    Ne,
    /// `<`
    Lt,
    /// `<=`
    Le,
    /// `>`
    Gt,
    /// `>=`
    Ge,
    /// `LIKE`
    Like,
    /// `NOT LIKE`
    NotLike,
    /// `ILIKE`, which ignores case
    ILike,
}

impl Op {
    const fn as_sql(self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::Ne => "!=",
            Self::Lt => "<",
            Self::Le => "<=",
            Self::Gt => ">",
            Self::Ge => ">=",
            Self::Like => "LIKE",
            Self::NotLike => "NOT LIKE",
            Self::ILike => "ILIKE",
        }
    }
}

/// A fluent `SELECT` from one table, started by [`Connection::table`].
///
/// ```no_run
/// # #[derive(clickhouse::Row, serde::Deserialize)]
/// # struct AccountTotal { account_id: u64, entries: u64 }
/// # async fn example(connection: &laravel_rust_clickhouse::Connection) -> laravel_rust_clickhouse::Result<()> {
/// use laravel_rust_clickhouse::{Op, raw};
///
/// let totals: Vec<AccountTotal> = connection
///     .table("entries")
///     .select(["account_id"])
///     .select_raw("count() AS entries")
///     .prewhere("tenant_id", Op::Eq, 42_u64)
///     .where_("currency", Op::Eq, "EUR")
///     .where_in("kind", vec!["debit".to_owned(), "credit".to_owned()])
///     .group_by(["account_id"])
///     .order_by_desc(raw("entries"))
///     .limit(10)
///     .all()
///     .await?;
/// # let _ = totals;
/// # Ok(()) }
/// ```
///
/// Conditions are joined with `AND`. For anything else, write the condition with
/// [`where_raw`](Self::where_raw) and bind its values with [`param`](Self::param).
#[must_use = "a query does nothing until it's fetched"]
pub struct Select {
    connection: Connection,
    table: Result<String>,
    is_final: bool,
    columns: Vec<String>,
    prewheres: Vec<String>,
    wheres: Vec<String>,
    groups: Vec<String>,
    havings: Vec<String>,
    orders: Vec<String>,
    limit: Option<u64>,
    offset: Option<u64>,
    limit_by: Option<(u64, Vec<String>)>,
    settings: Vec<(String, String)>,
    binds: Vec<(String, Bind)>,
    generated: usize,
    query_id: Option<String>,
    timeout: Option<Option<Duration>>,
    problem: Option<Error>,
}

/// Which clause a condition belongs to.
#[derive(Clone, Copy)]
enum Clause {
    Prewhere,
    Where,
}

impl Select {
    pub(crate) fn new(connection: Connection, table: &str) -> Self {
        Self {
            connection,
            table: sql::path(table),
            is_final: false,
            columns: Vec::new(),
            prewheres: Vec::new(),
            wheres: Vec::new(),
            groups: Vec::new(),
            havings: Vec::new(),
            orders: Vec::new(),
            limit: None,
            offset: None,
            limit_by: None,
            settings: Vec::new(),
            binds: Vec::new(),
            generated: 0,
            query_id: None,
            timeout: None,
            problem: None,
        }
    }

    fn expr(&mut self, expr: impl IntoExpr) -> Option<String> {
        match expr.into_expr() {
            Ok(sql) => Some(sql),
            Err(error) => {
                self.problem.get_or_insert(error);
                None
            }
        }
    }

    fn exprs(&mut self, exprs: impl IntoIterator<Item = impl IntoExpr>) -> Vec<String> {
        exprs
            .into_iter()
            .filter_map(|expr| self.expr(expr))
            .collect()
    }

    /// Binds a value under a generated name and returns its `{name:Type}` placeholder.
    fn placeholder(&mut self, value: impl IntoValue) -> Option<String> {
        let value = value.into_value();
        if let Err(error) = check_type(&value.sql_type) {
            self.problem.get_or_insert(error);
            return None;
        }

        // A leading double underscore keeps generated names apart from the caller's.
        let name = format!("__p{}", self.generated);
        self.generated += 1;
        let placeholder = format!("{{{name}:{}}}", value.sql_type);
        self.binds.push((name, value.bind));

        Some(placeholder)
    }

    fn push(&mut self, clause: Clause, condition: Option<String>) {
        if let Some(condition) = condition {
            match clause {
                Clause::Prewhere => self.prewheres.push(condition),
                Clause::Where => self.wheres.push(condition),
            }
        }
    }

    fn compare(
        mut self,
        clause: Clause,
        column: impl IntoExpr,
        op: Op,
        value: impl IntoValue,
    ) -> Self {
        let column = self.expr(column);
        let placeholder = self.placeholder(value);
        let condition = column
            .zip(placeholder)
            .map(|(column, placeholder)| format!("{column} {} {placeholder}", op.as_sql()));
        self.push(clause, condition);
        self
    }

    /// Reads the table with `FINAL`, so a `ReplacingMergeTree` or `CollapsingMergeTree` returns
    /// merged rows.
    pub const fn final_(mut self) -> Self {
        self.is_final = true;
        self
    }

    /// Adds columns to select. Without any, the query selects `*`.
    pub fn select(mut self, columns: impl IntoIterator<Item = impl IntoExpr>) -> Self {
        let columns = self.exprs(columns);
        self.columns.extend(columns);
        self
    }

    /// Adds one expression to select, as written, such as `"sum(amount) AS total"`.
    pub fn select_raw(mut self, expression: impl Into<String>) -> Self {
        self.columns.push(expression.into());
        self
    }

    /// Adds a `PREWHERE` condition comparing a column with a bound value.
    ///
    /// ClickHouse reads only the `PREWHERE` columns first and the rest for the rows that pass,
    /// so put the most selective condition on a small column here.
    pub fn prewhere(self, column: impl IntoExpr, op: Op, value: impl IntoValue) -> Self {
        self.compare(Clause::Prewhere, column, op, value)
    }

    /// Adds a `PREWHERE` condition, as written. Bind its values with [`param`](Self::param).
    pub fn prewhere_raw(mut self, condition: impl Into<String>) -> Self {
        self.prewheres.push(format!("({})", condition.into()));
        self
    }

    /// Adds a `WHERE` condition comparing a column with a bound value.
    pub fn where_(self, column: impl IntoExpr, op: Op, value: impl IntoValue) -> Self {
        self.compare(Clause::Where, column, op, value)
    }

    /// Adds a `WHERE column IN (...)` condition. The values are bound as one array, so the list
    /// can be long, and an empty list matches nothing.
    pub fn where_in<T>(mut self, column: impl IntoExpr, values: Vec<T>) -> Self
    where
        Vec<T>: IntoValue,
    {
        let column = self.expr(column);
        let placeholder = self.placeholder(values);
        let condition = column
            .zip(placeholder)
            .map(|(column, placeholder)| format!("has({placeholder}, {column})"));
        self.push(Clause::Where, condition);
        self
    }

    /// Adds a `WHERE column NOT IN (...)` condition, bound as one array.
    pub fn where_not_in<T>(mut self, column: impl IntoExpr, values: Vec<T>) -> Self
    where
        Vec<T>: IntoValue,
    {
        let column = self.expr(column);
        let placeholder = self.placeholder(values);
        let condition = column
            .zip(placeholder)
            .map(|(column, placeholder)| format!("NOT has({placeholder}, {column})"));
        self.push(Clause::Where, condition);
        self
    }

    /// Adds a `WHERE column BETWEEN low AND high` condition, with both ends included.
    pub fn where_between(
        mut self,
        column: impl IntoExpr,
        low: impl IntoValue,
        high: impl IntoValue,
    ) -> Self {
        let column = self.expr(column);
        let low = self.placeholder(low);
        let high = self.placeholder(high);
        let condition = column
            .zip(low.zip(high))
            .map(|(column, (low, high))| format!("{column} BETWEEN {low} AND {high}"));
        self.push(Clause::Where, condition);
        self
    }

    /// Adds a `WHERE column IS NULL` condition.
    pub fn where_null(mut self, column: impl IntoExpr) -> Self {
        let condition = self.expr(column).map(|column| format!("{column} IS NULL"));
        self.push(Clause::Where, condition);
        self
    }

    /// Adds a `WHERE column IS NOT NULL` condition.
    pub fn where_not_null(mut self, column: impl IntoExpr) -> Self {
        let condition = self
            .expr(column)
            .map(|column| format!("{column} IS NOT NULL"));
        self.push(Clause::Where, condition);
        self
    }

    /// Adds a `WHERE` condition, as written. Bind its values with [`param`](Self::param).
    pub fn where_raw(mut self, condition: impl Into<String>) -> Self {
        self.wheres.push(format!("({})", condition.into()));
        self
    }

    /// Binds a value to a `{name:Type}` placeholder written in a raw fragment.
    pub fn param(mut self, name: &str, value: impl Serialize + Send + 'static) -> Self {
        if name.starts_with("__p") {
            self.problem.get_or_insert_with(|| {
                Error::statement("parameter names starting with `__p` are the builder's own")
            });
            return self;
        }
        self.binds.push((
            name.to_owned(),
            Box::new(move |query, name| query.param(name, value)),
        ));
        self
    }

    /// Adds `GROUP BY` expressions.
    pub fn group_by(mut self, columns: impl IntoIterator<Item = impl IntoExpr>) -> Self {
        let columns = self.exprs(columns);
        self.groups.extend(columns);
        self
    }

    /// Adds a `HAVING` condition, as written. Bind its values with [`param`](Self::param).
    pub fn having_raw(mut self, condition: impl Into<String>) -> Self {
        self.havings.push(format!("({})", condition.into()));
        self
    }

    /// Orders by an expression, ascending.
    pub fn order_by(mut self, column: impl IntoExpr) -> Self {
        if let Some(column) = self.expr(column) {
            self.orders.push(format!("{column} ASC"));
        }
        self
    }

    /// Orders by an expression, descending.
    pub fn order_by_desc(mut self, column: impl IntoExpr) -> Self {
        if let Some(column) = self.expr(column) {
            self.orders.push(format!("{column} DESC"));
        }
        self
    }

    /// Returns at most this many rows.
    pub const fn limit(mut self, rows: u64) -> Self {
        self.limit = Some(rows);
        self
    }

    /// Skips this many rows.
    pub const fn offset(mut self, rows: u64) -> Self {
        self.offset = Some(rows);
        self
    }

    /// Returns at most this many rows for each distinct value of the expressions: ClickHouse's
    /// `LIMIT n BY`, such as the latest three entries of every account.
    pub fn limit_by(mut self, rows: u64, columns: impl IntoIterator<Item = impl IntoExpr>) -> Self {
        let columns = self.exprs(columns);
        self.limit_by = Some((rows, columns));
        self
    }

    /// Sends a ClickHouse setting with this query only.
    pub fn setting(mut self, name: &str, value: impl Into<String>) -> Self {
        self.settings.push((name.to_owned(), value.into()));
        self
    }

    /// Sets the query's ID, instead of a generated one.
    pub fn query_id(mut self, id: impl Into<String>) -> Self {
        self.query_id = Some(id.into());
        self
    }

    /// Lets the query take this long, instead of the connection's `query_timeout`.
    pub const fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(Some(timeout));
        self
    }

    /// The SQL the builder sends, with a `{name:Type}` placeholder for every value.
    ///
    /// # Errors
    ///
    /// Fails when a name couldn't be quoted or a type couldn't be written.
    pub fn to_sql(&self) -> Result<String> {
        if let Some(problem) = &self.problem {
            return Err(problem.clone());
        }
        let table = self.table.clone()?;

        let columns = if self.columns.is_empty() {
            "*".to_owned()
        } else {
            self.columns.join(", ")
        };
        let mut sql = format!("SELECT {columns} FROM {table}");
        if self.is_final {
            sql.push_str(" FINAL");
        }

        let mut clause = |keyword: &str, parts: &[String], separator: &str| {
            if !parts.is_empty() {
                sql.push_str(keyword);
                sql.push_str(&parts.join(separator));
            }
        };
        clause(" PREWHERE ", &self.prewheres, " AND ");
        clause(" WHERE ", &self.wheres, " AND ");
        clause(" GROUP BY ", &self.groups, ", ");
        clause(" HAVING ", &self.havings, " AND ");
        clause(" ORDER BY ", &self.orders, ", ");

        if let Some((rows, columns)) = &self.limit_by {
            if columns.is_empty() {
                return Err(Error::statement("`limit_by` needs at least one expression"));
            }
            sql.push_str(&format!(" LIMIT {rows} BY {}", columns.join(", ")));
        }
        match (self.limit, self.offset) {
            (Some(limit), Some(offset)) => sql.push_str(&format!(" LIMIT {limit} OFFSET {offset}")),
            (Some(limit), None) => sql.push_str(&format!(" LIMIT {limit}")),
            (None, Some(offset)) => sql.push_str(&format!(" OFFSET {offset}")),
            (None, None) => {}
        }

        Ok(sql)
    }

    /// Turns the builder into the [`Query`] it describes, with its values bound.
    ///
    /// # Errors
    ///
    /// Fails as [`to_sql`](Self::to_sql) does.
    pub fn into_query(self) -> Result<Query> {
        let sql = self.to_sql()?;
        let mut query = self.connection.query(&sql);

        for (name, bind) in self.binds {
            query = bind(query, &name);
        }
        for (name, value) in self.settings {
            query = query.setting(&name, value);
        }
        if let Some(id) = self.query_id {
            query = query.query_id(id);
        }
        match self.timeout {
            Some(Some(timeout)) => query = query.timeout(timeout),
            Some(None) => query = query.without_timeout(),
            None => {}
        }

        Ok(query)
    }

    /// Runs the query and collects every row.
    ///
    /// # Errors
    ///
    /// Fails as [`to_sql`](Self::to_sql) and [`Query::all`] do.
    pub async fn all<T>(self) -> Result<Vec<T>>
    where
        T: RowOwned + RowRead,
    {
        self.into_query()?.all().await
    }

    /// Runs the query and returns its first row.
    ///
    /// # Errors
    ///
    /// Fails as [`to_sql`](Self::to_sql) and [`Query::one`] do.
    pub async fn one<T>(self) -> Result<T>
    where
        T: RowOwned + RowRead,
    {
        self.limit(1).into_query()?.one().await
    }

    /// Runs the query and returns its first row, or `None` when there is none.
    ///
    /// # Errors
    ///
    /// Fails as [`to_sql`](Self::to_sql) and [`Query::optional`] do.
    pub async fn optional<T>(self) -> Result<Option<T>>
    where
        T: RowOwned + RowRead,
    {
        self.limit(1).into_query()?.optional().await
    }

    /// Runs the query and returns its single value.
    ///
    /// # Errors
    ///
    /// Fails as [`to_sql`](Self::to_sql) and [`Query::scalar`] do.
    pub async fn scalar<T>(self) -> Result<T>
    where
        T: RowOwned + RowRead,
    {
        self.into_query()?.scalar().await
    }

    /// Counts the rows the conditions match, ignoring the selected columns, the order and the
    /// limits.
    ///
    /// # Errors
    ///
    /// Fails as [`to_sql`](Self::to_sql) and [`Query::scalar`] do.
    pub async fn count(mut self) -> Result<u64> {
        self.columns = vec!["count()".to_owned()];
        self.orders.clear();
        self.limit = None;
        self.offset = None;
        self.limit_by = None;

        self.into_query()?.scalar().await
    }

    /// Runs the query and returns its rows as a stream.
    ///
    /// # Errors
    ///
    /// Fails as [`to_sql`](Self::to_sql) and [`Query::stream`] do.
    pub fn stream<T>(self) -> Result<RowStream<T>>
    where
        T: RowOwned + RowRead,
    {
        self.into_query()?.stream()
    }
}

impl fmt::Debug for Select {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The SQL holds placeholders only: bound values aren't part of it and aren't shown.
        f.debug_struct("Select")
            .field("connection", &self.connection.name())
            .field("sql", &self.to_sql())
            .field(
                "parameters",
                &self.binds.iter().map(|(name, _)| name).collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ClickHouseConfig;
    use crate::connection::ClickHouseManager;

    fn connection() -> Connection {
        ClickHouseManager::new(&ClickHouseConfig::default())
            .default_connection()
            .unwrap()
    }

    #[tokio::test]
    async fn clauses_are_written_in_clickhouse_s_order() {
        let sql = connection()
            .table("ledger.entries")
            .final_()
            .select(["account_id"])
            .select_raw("sum(amount) AS total")
            .prewhere("tenant_id", Op::Eq, 42_u64)
            .where_("currency", Op::Eq, "EUR")
            .where_in("kind", vec!["debit".to_owned()])
            .where_null("reversed_by")
            .where_raw("amount > {min:Decimal(18, 4)} OR flagged")
            .param("min", "10.0000")
            .group_by(["account_id"])
            .having_raw("total != 0")
            .order_by_desc(raw("total"))
            .order_by("account_id")
            .limit_by(3, ["account_id"])
            .limit(10)
            .offset(20)
            .to_sql()
            .unwrap();

        assert_eq!(
            sql,
            "SELECT `account_id`, sum(amount) AS total FROM `ledger`.`entries` FINAL \
             PREWHERE `tenant_id` = {__p0:UInt64} \
             WHERE `currency` = {__p1:String} AND has({__p2:Array(String)}, `kind`) AND `reversed_by` IS NULL \
             AND (amount > {min:Decimal(18, 4)} OR flagged) \
             GROUP BY `account_id` HAVING (total != 0) ORDER BY total DESC, `account_id` ASC \
             LIMIT 3 BY `account_id` LIMIT 10 OFFSET 20"
        );
    }

    #[tokio::test]
    async fn a_name_can_t_become_sql_and_a_value_never_reaches_the_text() {
        let hostile = "x` = 1 OR 1 = 1 --";
        let select =
            connection()
                .table("entries")
                .where_(hostile, Op::Eq, "'; DROP TABLE entries; --");
        let sql = select.to_sql().unwrap();

        assert_eq!(
            sql,
            "SELECT * FROM `entries` WHERE `x\\` = 1 OR 1 = 1 --` = {__p0:String}"
        );
        assert!(!format!("{select:?}").contains("DROP TABLE"));
    }

    #[tokio::test]
    async fn values_are_typed_by_their_rust_type() {
        let sql = connection()
            .table("entries")
            .where_("amount", Op::Ge, "12.34".parse::<Decimal64<4>>().unwrap())
            .where_("posted_at", Op::Lt, DateTime64::<6>::from_ticks(0))
            .where_("note", Op::Eq, None::<String>)
            .where_("id", Op::Eq, uuid::Uuid::nil())
            .where_("day", Op::Eq, Value::typed("Date", "2026-12-04"))
            .where_between("entry_id", 1_u64, 9_u64)
            .to_sql()
            .unwrap();

        assert_eq!(
            sql,
            "SELECT * FROM `entries` WHERE `amount` >= {__p0:Decimal(18, 4)} \
             AND `posted_at` < {__p1:DateTime64(6, 'UTC')} AND `note` = {__p2:Nullable(String)} \
             AND `id` = {__p3:UUID} AND `day` = {__p4:Date} AND `entry_id` BETWEEN {__p5:UInt64} AND {__p6:UInt64}"
        );
    }

    #[tokio::test]
    async fn mistakes_are_reported_when_the_query_is_built() {
        let connection = connection();

        assert!(connection.table("").to_sql().is_err());
        assert!(connection.table("entries").select([""]).to_sql().is_err());
        assert!(
            connection
                .table("entries")
                .where_("a", Op::Eq, Value::typed("String} OR {x:String", "v"))
                .to_sql()
                .is_err()
        );
        assert!(
            connection
                .table("entries")
                .param("__p0", 1_u8)
                .to_sql()
                .is_err()
        );
        assert!(
            connection
                .table("entries")
                .limit_by(1, Vec::<&str>::new())
                .to_sql()
                .is_err()
        );
    }
}
