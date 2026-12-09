#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("Failed to connect to database: `{0}`")]
    ConnectionFailed(String),
    #[error("SQLite failure: `{1}`")]
    SqliteFailure(std::ffi::c_int, String),
    #[error("Null value")]
    NullValue, // Not in rusqlite
    #[error("API misuse: `{0}`")]
    Misuse(String), // Not in rusqlite
    #[error("Execute returned rows")]
    ExecuteReturnedRows,
    #[error("Query returned no rows")]
    QueryReturnedNoRows,
    #[error("Invalid column name: `{0}`")]
    InvalidColumnName(String),
    #[error("SQL conversion failure: `{0}`")]
    ToSqlConversionFailure(crate::BoxError),
    #[error("Sync is not supported in databases opened in {0} mode.")]
    SyncNotSupported(String), // Not in rusqlite
    #[error("Loading extension is only supported in local databases.")]
    LoadExtensionNotSupported, // Not in rusqlite
    #[error("Authorizer is only supported in local databases.")]
    AuthorizerNotSupported, // Not in rusqlite
    #[error("Update hooks are only supported in local databases.")]
    UpdateHookNotSupported, // Not in rusqlite
    #[error("Column not found: {0}")]
    ColumnNotFound(i32), // Not in rusqlite
    #[error("Hrana: `{0}`")]
    Hrana(crate::BoxError), // Not in rusqlite
    #[error("Write delegation: `{0}`")]
    WriteDelegation(crate::BoxError), // Not in rusqlite
    #[error("bincode: `{0}`")]
    Bincode(crate::BoxError),
    #[error("invalid column index")]
    InvalidColumnIndex,
    #[error("invalid column type")]
    InvalidColumnType,
    #[error("syntax error around L{0}:{1}: `{2}`")]
    Sqlite3SyntaxError(u64, usize, String),
    #[error("unsupported statement")]
    Sqlite3UnsupportedStatement,
    #[error("sqlite3 parser error: `{0}`")]
    Sqlite3ParserError(crate::BoxError),
    #[error("Remote SQlite failure: `{0}:{1}:{2}`")]
    RemoteSqliteFailure(i32, i32, String),
    #[error("replication error: {0}")]
    Replication(crate::BoxError),
    #[error("path has invalid UTF-8")]
    InvalidUTF8Path,
    #[error("freeze is not supported in {0} mode.")]
    FreezeNotSupported(String),
    #[error("connection has reached an invalid state, started with {0}")]
    InvalidParserState(String),
    #[error("TLS error: {0}")]
    InvalidTlsConfiguration(std::io::Error),
    #[error("Transactional batch error: {0}")]
    TransactionalBatchError(String),
    #[error("Invalid blob size, expected {0}")]
    InvalidBlobSize(usize),
    #[error("sync error: {0}")]
    Sync(crate::BoxError),
    #[error("WAL frame insert conflict")]
    WalConflict,
    #[error("Reserved bytes not supported")]
    ReservedBytesNotSupported,
}

impl Error {
    /// The server expired the Hrana stream the statement was sent on, because
    /// nothing used the stream for too long (about 10 seconds on
    /// libsql-server). Only remote connections return it.
    ///
    /// Statements outside a transaction keep no stream, so this is the error
    /// of a transaction's statement: the transaction has been rolled back,
    /// and its remaining statements fail too, see
    /// [`Error::is_transaction_lost`]. Run it again from its start.
    pub fn is_stream_expired(&self) -> bool {
        #[cfg(feature = "hrana")]
        if let Some(crate::hrana::HranaError::StreamExpired(_)) = self.hrana() {
            return true;
        }
        false
    }

    /// The server does not know the Hrana stream the statement was sent on,
    /// for example because the server restarted. Only remote connections
    /// return it. What [`Error::is_stream_expired`] says about transactions
    /// and connections applies here too.
    pub fn is_invalid_baton(&self) -> bool {
        #[cfg(feature = "hrana")]
        if let Some(crate::hrana::HranaError::InvalidBaton(_)) = self.hrana() {
            return true;
        }
        false
    }

    /// The transaction this statement belongs to is gone: its stream expired
    /// or the server lost it, now or on an earlier statement. Nothing of the
    /// transaction was committed; run it again from its start.
    ///
    /// Every statement of the transaction fails with it from then on, so
    /// that the rest of the transaction does not run statement by
    /// statement, each one committed on its own:
    ///
    /// - a [`Transaction`](crate::Transaction) until it is dropped, `commit`
    ///   and `rollback` included;
    /// - a transaction begun with `BEGIN` as a statement until its `COMMIT`
    ///   or `ROLLBACK`, which fails with it one last time, or until
    ///   [`Connection::reset`](crate::Connection::reset). After that the
    ///   connection runs statements again.
    ///
    /// A request that timed out also gives the transaction up, but is not
    /// this error: see [`Error::is_request_timeout`].
    pub fn is_transaction_lost(&self) -> bool {
        #[cfg(feature = "hrana")]
        if let Some(crate::hrana::HranaError::StreamClosed(_)) = self.hrana() {
            return true;
        }
        self.is_stream_expired() || self.is_invalid_baton()
    }

    /// The server answered `429 Too Many Requests`: it was too busy to open
    /// the stream the statement needed, and nothing of the statement ran.
    /// Only remote connections return it, after one retry unless
    /// `Builder::retry(false)`.
    pub fn is_server_busy(&self) -> bool {
        #[cfg(feature = "hrana")]
        if let Some(crate::hrana::HranaError::ServerBusy(_)) = self.hrana() {
            return true;
        }
        false
    }

    /// The statement waited `Builder::acquire_timeout` for its turn among
    /// the database's `Builder::max_concurrent_requests` and did not get
    /// one. Nothing was sent. Only remote connections return it.
    pub fn is_acquire_timeout(&self) -> bool {
        #[cfg(feature = "hrana")]
        if let Some(crate::hrana::HranaError::AcquireTimeout(..)) = self.hrana() {
            return true;
        }
        false
    }

    /// The server did not answer within `Builder::request_timeout`. Whether
    /// it ran the statement is not known: a write outside a transaction may
    /// or may not have happened, and a transaction is given up (see
    /// [`Error::is_transaction_lost`], which is not true for this error:
    /// a `COMMIT` that timed out may have committed). Only remote
    /// connections return it.
    pub fn is_request_timeout(&self) -> bool {
        #[cfg(feature = "hrana")]
        if let Some(crate::hrana::HranaError::RequestTimeout(_)) = self.hrana() {
            return true;
        }
        false
    }

    /// An HTTP/2 server refused the request before processing it
    /// (`REFUSED_STREAM`, or a `GOAWAY` that leaves the request out), so
    /// nothing of the statement ran. Only remote connections return it,
    /// after one retry unless `Builder::retry(false)`.
    pub fn is_not_processed(&self) -> bool {
        #[cfg(feature = "hrana")]
        if let Some(crate::hrana::HranaError::NotProcessed(_)) = self.hrana() {
            return true;
        }
        false
    }

    #[cfg(feature = "hrana")]
    fn hrana(&self) -> Option<&crate::hrana::HranaError> {
        match self {
            Error::Hrana(e) => e.downcast_ref(),
            _ => None,
        }
    }
}

#[cfg(feature = "hrana")]
impl From<crate::hrana::HranaError> for Error {
    fn from(e: crate::hrana::HranaError) -> Self {
        Error::Hrana(e.into())
    }
}

#[cfg(feature = "sync")]
impl From<crate::sync::SyncError> for Error {
    fn from(e: crate::sync::SyncError) -> Self {
        Error::Sync(e.into())
    }
}

impl From<std::convert::Infallible> for Error {
    fn from(_: std::convert::Infallible) -> Self {
        unreachable!()
    }
}

#[cfg(feature = "core")]
pub(crate) fn error_from_handle(raw: *mut libsql_sys::ffi::sqlite3) -> String {
    let errmsg = unsafe { libsql_sys::ffi::sqlite3_errmsg(raw) };
    sqlite_errmsg_to_string(errmsg)
}

#[cfg(feature = "core")]
pub(crate) fn extended_error_code(raw: *mut libsql_sys::ffi::sqlite3) -> std::ffi::c_int {
    unsafe { libsql_sys::ffi::sqlite3_extended_errcode(raw) }
}

#[cfg(feature = "core")]
pub fn error_from_code(code: i32) -> String {
    let errmsg = unsafe { libsql_sys::ffi::sqlite3_errstr(code) };
    sqlite_errmsg_to_string(errmsg)
}

#[cfg(feature = "core")]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub fn sqlite_errmsg_to_string(errmsg: *const std::ffi::c_char) -> String {
    let errmsg = unsafe { std::ffi::CStr::from_ptr(errmsg) }.to_bytes();
    String::from_utf8_lossy(errmsg).to_string()
}

#[cfg(feature = "replication")]
impl From<bincode::Error> for Error {
    fn from(e: bincode::Error) -> Self {
        Error::Bincode(e.into())
    }
}
