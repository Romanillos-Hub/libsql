use std::collections::VecDeque;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::auth::{AuthContext, Authorization};
use crate::params::{IntoParams, Params};
use crate::rows::Rows;
use crate::statement::Statement;
use crate::transaction::Transaction;
use crate::{Result, TransactionBehavior};

pub type AuthHook = Arc<dyn Fn(&AuthContext) -> Authorization>;

pub type UpdateHook = dyn Fn(Op, &str, &str, i64) + Send + Sync;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Op {
    Insert = 0,
    Delete = 1,
    Update = 2,
}

#[async_trait::async_trait]
pub(crate) trait Conn {
    async fn execute(&self, sql: &str, params: Params) -> Result<u64>;

    async fn execute_batch(&self, sql: &str) -> Result<BatchRows>;

    async fn execute_transactional_batch(&self, sql: &str) -> Result<BatchRows>;

    async fn prepare(&self, sql: &str) -> Result<Statement>;

    async fn query(&self, sql: &str, params: Params) -> Result<Rows> {
        let stmt = self.prepare(sql).await?;

        stmt.query(params).await
    }

    /// Like `query`, for connections that can tell reading the rows as they
    /// are asked for from having them all at once.
    async fn query_stream(&self, sql: &str, params: Params) -> Result<Rows> {
        self.query(sql, params).await
    }

    async fn transaction(&self, tx_behavior: TransactionBehavior) -> Result<Transaction>;

    fn interrupt(&self) -> Result<()>;

    fn busy_timeout(&self, timeout: Duration) -> Result<()>;

    fn is_autocommit(&self) -> bool;

    fn changes(&self) -> u64;

    fn total_changes(&self) -> u64;

    fn last_insert_rowid(&self) -> i64;

    async fn reset(&self);

    fn set_reserved_bytes(&self, _reserved_bytes: i32) -> Result<()> {
        Err(crate::Error::ReservedBytesNotSupported)
    }

    fn get_reserved_bytes(&self) -> Result<i32> {
        Err(crate::Error::ReservedBytesNotSupported)
    }

    fn enable_load_extension(&self, _onoff: bool) -> Result<()> {
        Err(crate::Error::LoadExtensionNotSupported)
    }

    fn load_extension(&self, _dylib_path: &Path, _entry_point: Option<&str>) -> Result<()> {
        Err(crate::Error::LoadExtensionNotSupported)
    }

    fn authorizer(&self, _hook: Option<AuthHook>) -> Result<()> {
        Err(crate::Error::AuthorizerNotSupported)
    }

    fn add_update_hook(&self, _cb: Box<dyn Fn(Op, &str, &str, i64) + Send + Sync>) -> Result<()> {
        Err(crate::Error::UpdateHookNotSupported)
    }
}

/// A set of rows returned from `execute_batch`/`execute_transactional_batch`. It is essentially
/// rows of rows for each statement in the batch call.
///
/// # Note
///
/// All rows will be materialized in memory, if you would like to stream them then use `query`
/// instead as this is optimized better for memory usage.
pub struct BatchRows {
    inner: VecDeque<Option<Rows>>,
    skip_last_amt: usize,
}

impl BatchRows {
    #[allow(unused)]
    pub(crate) fn empty() -> Self {
        Self {
            inner: VecDeque::new(),
            skip_last_amt: 0,
        }
    }

    #[cfg(any(feature = "hrana", feature = "core"))]
    pub(crate) fn new(rows: Vec<Option<Rows>>) -> Self {
        Self {
            inner: rows.into(),
            skip_last_amt: 0,
        }
    }

    #[cfg(feature = "hrana")]
    pub(crate) fn new_skip_last(rows: Vec<Option<Rows>>, skip_last_amt: usize) -> Self {
        Self {
            inner: rows.into(),
            skip_last_amt,
        }
    }

    /// Get the next set of rows, it is wrapped in two options, if the first option returns `None`
    /// then the set of batch statement results has ended. If the inner option returns `None` then
    /// the statement was never executed (potentially due to a conditional).
    pub fn next_stmt_row(&mut self) -> Option<Option<Rows>> {
        if self.inner.len() <= self.skip_last_amt {
            return None;
        }

        self.inner.pop_front()
    }
}

impl fmt::Debug for BatchRows {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BatchRows").finish()
    }
}

/// A connection to some libsql database, this can be a remote one or a local one.
#[derive(Clone)]
pub struct Connection {
    pub(crate) conn: Arc<dyn Conn + Send + Sync>,
}

impl Connection {
    /// Execute sql query provided some type that implements [`IntoParams`] returning
    /// on success the number of rows that were changed.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # async fn run(conn: &libsql::Connection) {
    /// # use libsql::params;
    /// conn.execute("INSERT INTO foo (id) VALUES (?1)", [42]).await.unwrap();
    /// conn.execute("INSERT INTO foo (id, name) VALUES (?1, ?2)", params![42, "baz"]).await.unwrap();
    /// # }
    /// ```
    ///
    /// For more info on how to pass params check [`IntoParams`]'s docs.
    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> Result<u64> {
        tracing::trace!("executing `{}`", sql);
        self.conn.execute(sql, params.into_params()?).await
    }

    /// Execute a batch set of statements.
    ///
    /// # Return
    ///
    /// This returns a `BatchRows` currently only the `remote` and `local` connection supports this feature and
    /// all other connection types will return an empty set always.
    pub async fn execute_batch(&self, sql: &str) -> Result<BatchRows> {
        tracing::trace!("executing batch `{}`", sql);
        self.conn.execute_batch(sql).await
    }

    /// Execute a batch set of statements atomically in a transaction.
    ///
    /// # Return
    ///
    /// This returns a `BatchRows` currently only the `remote` and `local` connection supports this feature and
    /// all other connection types will return an empty set always.
    pub async fn execute_transactional_batch(&self, sql: &str) -> Result<BatchRows> {
        tracing::trace!("executing batch transactional `{}`", sql);
        self.conn.execute_transactional_batch(sql).await
    }

    /// Execute sql query provided some type that implements [`IntoParams`] returning
    /// on success the [`Rows`].
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # async fn run(conn: &libsql::Connection) {
    /// # use libsql::params;
    /// conn.query("SELECT foo FROM bar WHERE id = ?1", [42]).await.unwrap();
    /// conn.query("SELECT foo FROM bar WHERE id = ?1 AND name = ?2", params![42, "baz"]).await.unwrap();
    /// # }
    /// ```
    /// For more info on how to pass params check [`IntoParams`]'s docs and on how to
    /// extract values out of the rows check the [`Rows`] docs.
    ///
    /// # Remote connections
    ///
    /// The query is one HTTP request, and all its rows are in memory when
    /// this returns, so it does not matter whether they are read to the
    /// end. For a result too large to hold in memory use
    /// [`Connection::query_stream`].
    ///
    /// Outside a transaction the request opens a stream on the server, runs
    /// the statement and closes the stream: nothing is left there to expire
    /// or to close. Inside a transaction it goes on the transaction's
    /// stream.
    pub async fn query(&self, sql: &str, params: impl IntoParams) -> Result<Rows> {
        tracing::trace!("querying `{}`", sql);
        self.conn.query(sql, params.into_params()?).await
    }

    /// Execute a query whose rows are read from the server as they are asked
    /// for, instead of all at once: for results that may not fit in memory.
    ///
    /// Only remote connections tell it from [`Connection::query`], and only
    /// for a statement that reads.
    ///
    /// **Read the rows to the end.** The rows are the body of an HTTP
    /// response that is still arriving. If the [`Rows`] are dropped before
    /// the last row was read, the rest of the response is not read (it may
    /// be large, which is why it is streamed), and the HTTP client can only
    /// close the TCP connection it is on: the next request pays for a new
    /// connection and, over `https`, a new TLS handshake. Nothing else is
    /// lost, and a transaction goes on. If you only want the first rows,
    /// use [`Connection::query`] with a `LIMIT`. Over HTTP/2 dropping them
    /// costs nothing: the client gives up a stream of the connection, which
    /// the other requests go on using.
    ///
    /// Outside a transaction the rows also cost a stream on the server for
    /// as long as they are being read, and a second, small request to close
    /// that stream, sent in the background when the last row was read or
    /// the [`Rows`] are dropped. Until then they hold one of the database's
    /// `max_concurrent_requests`: do not wait for another statement while
    /// holding them if every other slot may be taken the same way. That
    /// statement would wait until `acquire_timeout` and fail. Inside a
    /// transaction the rows are read on the transaction's stream.
    ///
    /// The database's `request_timeout` covers the request up to its first
    /// rows, not the reading of the rest.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # async fn run(conn: &libsql::Connection) -> libsql::Result<()> {
    /// let mut rows = conn.query_stream("SELECT payload FROM events", ()).await?;
    /// while let Some(row) = rows.next().await? {
    ///     // one row in memory at a time
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn query_stream(&self, sql: &str, params: impl IntoParams) -> Result<Rows> {
        tracing::trace!("querying, with streamed rows, `{}`", sql);
        self.conn.query_stream(sql, params.into_params()?).await
    }

    /// Prepares a cached statement.
    pub async fn prepare(&self, sql: &str) -> Result<Statement> {
        tracing::trace!("preparing `{}`", sql);
        self.conn.prepare(sql).await
    }

    /// Begin a new transaction in `DEFERRED` mode, which is the default.
    pub async fn transaction(&self) -> Result<Transaction> {
        tracing::trace!("starting deferred transaction");
        self.transaction_with_behavior(TransactionBehavior::Deferred)
            .await
    }

    /// Begin a new transaction in the given [`TransactionBehavior`].
    pub async fn transaction_with_behavior(
        &self,
        tx_behavior: TransactionBehavior,
    ) -> Result<Transaction> {
        tracing::trace!("starting {:?} transaction", tx_behavior);
        self.conn.transaction(tx_behavior).await
    }

    /// Cancel ongoing operations and return at earliest opportunity.
    pub fn interrupt(&self) -> Result<()> {
        self.conn.interrupt()
    }

    pub fn busy_timeout(&self, timeout: Duration) -> Result<()> {
        self.conn.busy_timeout(timeout)
    }

    /// Check whether libsql is in `autocommit` or not.
    pub fn is_autocommit(&self) -> bool {
        self.conn.is_autocommit()
    }

    /// Check the amount of changes the last query created.
    pub fn changes(&self) -> u64 {
        self.conn.changes()
    }

    /// Check the total amount of changes the connection has done.
    pub fn total_changes(&self) -> u64 {
        self.conn.total_changes()
    }

    /// Check the last inserted row id.
    pub fn last_insert_rowid(&self) -> i64 {
        self.conn.last_insert_rowid()
    }

    /// Reset the connection.
    ///
    /// On a remote connection this closes the connection's stream on the
    /// server, with one request, if a stream is open: what was not committed
    /// on it is rolled back, and the next statement opens a new stream. The
    /// server's answer is waited for 5 seconds at most.
    ///
    /// It also ends a transaction that was begun with `BEGIN` as a statement
    /// and then lost (see [`Error::is_transaction_lost`](crate::Error::is_transaction_lost)).
    pub async fn reset(&self) {
        self.conn.reset().await
    }

    pub fn set_reserved_bytes(&self, reserved_bytes: i32) -> Result<()> {
        self.conn.set_reserved_bytes(reserved_bytes)
    }

    pub fn get_reserved_bytes(&self) -> Result<i32> {
        self.conn.get_reserved_bytes()
    }

    /// Enable loading SQLite extensions from SQL queries and Rust API.
    ///
    /// See [`load_extension`](Connection::load_extension) documentation for more details.
    pub fn load_extension_enable(&self) -> Result<()> {
        self.conn.enable_load_extension(true)
    }

    /// Disable loading SQLite extensions from SQL queries and Rust API.
    ///
    /// See [`load_extension`](Connection::load_extension) documentation for more details.
    pub fn load_extension_disable(&self) -> Result<()> {
        self.conn.enable_load_extension(false)
    }

    /// Load a SQLite extension from a dynamic library at `dylib_path`, specifying optional
    /// entry point `entry_point`.
    ///
    /// # Security
    ///
    /// Loading extensions from dynamic libraries is a potential security risk, as it allows
    /// arbitrary code execution. Only load extensions that you trust.
    ///
    /// Extension loading is disabled by default. Please use the [`load_extension_enable`](Connection::load_extension_enable)
    /// method to enable it. It's recommended to disable extension loading after you're done
    /// loading extensions to avoid SQL injection attacks from loading extensions.
    ///
    /// See SQLite's documentation on `sqlite3_load_extension` for more information:
    /// https://sqlite.org/c3ref/load_extension.html
    pub fn load_extension<P: AsRef<Path>>(
        &self,
        dylib_path: P,
        entry_point: Option<&str>,
    ) -> Result<()> {
        self.conn.load_extension(dylib_path.as_ref(), entry_point)
    }

    pub fn authorizer(&self, hook: Option<AuthHook>) -> Result<()> {
        self.conn.authorizer(hook)
    }

    pub fn add_update_hook(&self, cb: Box<UpdateHook>) -> Result<()> {
        self.conn.add_update_hook(cb)
    }
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection").finish()
    }
}
