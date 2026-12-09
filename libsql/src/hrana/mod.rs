#![allow(dead_code)]

pub mod connection;

cfg_remote! {
    pub mod hyper;
}

mod cursor;
#[cfg(test)]
pub(crate) mod fake;
pub(crate) mod shared;
mod stream;
pub mod transaction;

use crate::hrana::cursor::{Cursor, Error, OwnedCursorStep};
use crate::hrana::stream::HranaStream;
use crate::parser::StmtKind;
use crate::{params::Params, ValueType};
use bytes::Bytes;
use futures::{Stream, StreamExt};
pub use libsql_hrana::proto;
use libsql_hrana::proto::{Batch, BatchResult, Col, Stmt, StmtResult};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::{Context, Poll};

use super::rows::{ColumnsInner, RowInner, RowsInner};

pub(crate) type Result<T> = std::result::Result<T, HranaError>;

/// Information about the current session: the server-generated cookie
/// and the URL that should be used for further communication.
#[derive(Clone, Debug, Default)]
struct Cookie {
    baton: Option<String>,
    base_url: Option<String>,
}

pub trait HttpSend: Clone {
    type Stream: Stream<Item = std::io::Result<Bytes>> + Unpin;
    type Result: Future<Output = Result<Self::Stream>>;
    fn http_send(&self, url: Arc<str>, auth: Arc<str>, body: String) -> Self::Result;

    /// Schedule sending a HTTP post request without waiting for the completion.
    fn oneshot(self, url: Arc<str>, auth: Arc<str>, body: String);

    /// Like [`HttpSend::oneshot`], for the request that closes a stream:
    /// `slot` is the stream's place among the database's concurrent
    /// requests, to give back when the server has answered.
    fn oneshot_holding(
        self,
        url: Arc<str>,
        auth: Arc<str>,
        body: String,
        slot: Option<shared::Slot>,
    ) where
        Self: Sized,
    {
        self.oneshot(url, auth, body);
        drop(slot);
    }

    /// The limit on requests in flight, the retry rule and the counters that
    /// every stream sending through this client shares. `None`: no limit, no
    /// retry and nothing counted.
    fn shared(&self) -> Option<Arc<shared::Shared>> {
        None
    }
}

pub enum HttpBody<S> {
    Body(Option<Bytes>),
    Stream(S),
}

impl<S> From<Bytes> for HttpBody<S> {
    fn from(value: Bytes) -> Self {
        HttpBody::Body(Some(value))
    }
}

impl<S> Stream for HttpBody<S>
where
    S: Stream<Item = std::io::Result<Bytes>> + Unpin,
{
    type Item = std::io::Result<Bytes>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.get_mut() {
            HttpBody::Body(bytes) => {
                if let Some(bytes) = bytes.take() {
                    Poll::Ready(Some(Ok(bytes)))
                } else {
                    Poll::Ready(None)
                }
            }
            HttpBody::Stream(stream) => {
                let pinned = Pin::new(stream);
                pinned.poll_next(cx)
            }
        }
    }
}

/// Not exhaustive: this fork has added variants (`StreamExpired`,
/// `InvalidBaton`, `ServerBusy`, `AcquireTimeout`, `RequestTimeout`) and may
/// add more. Prefer the `is_*` methods of [`crate::Error`] to matching on it
/// or on its text.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum HranaError {
    #[error("unexpected response: `{0}`")]
    UnexpectedResponse(String),
    #[error("stream closed: `{0}`")]
    StreamClosed(String),
    #[error("stream error: `{0:?}`")]
    StreamError(proto::Error),
    #[error("cursor error: `{0}`")]
    CursorError(CursorResponseError),
    #[error("json error: `{0}`")]
    Json(#[from] serde_json::Error),
    #[error("http error: `{0}`")]
    Http(String),
    #[error("api error: `{0}`")]
    Api(String),
    /// The server expired the stream because no request used it for too long
    /// (about 10 seconds on libsql-server). A transaction on it was rolled
    /// back.
    #[error("stream expired: `{0}`")]
    StreamExpired(String),
    /// The server does not know the stream's baton: it restarted, the request
    /// reached another server, or an earlier response was lost. A transaction
    /// on the stream is gone.
    #[error("invalid baton: `{0}`")]
    InvalidBaton(String),
    /// The server answered `429 Too Many Requests`. libsql-server does when
    /// it cannot open the database connection a new stream needs, so nothing
    /// of the request ran.
    #[error("server busy: `{0}`")]
    ServerBusy(String),
    /// The database's `max_concurrent_requests` were all in flight (or held
    /// by open transactions) for the whole `acquire_timeout`. Nothing was
    /// sent.
    #[error("no free slot among the {1} concurrent requests of the database after {0:?}")]
    AcquireTimeout(std::time::Duration, usize),
    /// The server did not answer the request within the database's
    /// `request_timeout`. Whether it ran the request is not known. The
    /// stream the request was on is given up, and a transaction on it lost.
    #[error("no answer from the server after {0:?}")]
    RequestTimeout(std::time::Duration),
    /// An HTTP/2 server refused the request before processing it: it reset
    /// the request's stream with `REFUSED_STREAM`, or is closing the
    /// connection (`GOAWAY`) and says it will not process this request.
    /// Nothing of the request ran.
    #[error("the server did not process the request: `{0}`")]
    NotProcessed(String),
}

/// How the client tells what happened from an HTTP response whose status is
/// not `200 OK`. The texts are libsql-server's: a server that words them
/// differently gets [`HranaError::Api`], which is safe (see below) but
/// loses the typed error.
///
/// | Status | Body | Error | What the client does |
/// |---|---|---|---|
/// | 429 | any | `ServerBusy` | Sends the request again, once, if it opens its stream: libsql-server answers 429 only when it cannot open the stream's database connection, before anything runs. |
/// | 400 | JSON with `"code": "STREAM_EXPIRED"` | `StreamExpired` | Forgets the baton; a transaction on the stream is lost. |
/// | 400 | one of [`INVALID_BATON_BODIES`], as plain text | `InvalidBaton` | The same. |
/// | other | any | `Api` | Nothing: the baton is kept and nothing is sent again. |
///
/// The fallback is safe because it never sends anything twice. Its cost is
/// upstream's behaviour: a connection whose stream the server lost keeps
/// failing on that stream until `reset()` (a `Connection::transaction` is
/// simply dropped).
///
/// The one row that assumes something about the server is the first: a
/// server, or a proxy in front of it, that can answer 429 *after* it started
/// running a request would see a write sent twice. Against such a server,
/// build the database with `retry(false)`.
const STREAM_EXPIRED_CODE: &str = "STREAM_EXPIRED";

/// See [`STREAM_EXPIRED_CODE`]. libsql-server's `ProtocolError`s for a baton
/// it cannot use (`libsql-server/src/hrana/http/stream.rs`).
const INVALID_BATON_BODIES: [&str; 3] = [
    "Received an invalid baton",
    "Received a baton that has already been used",
    "Stream for this baton was closed",
];

impl HranaError {
    /// The error for an HTTP response whose status is not `200 OK`, by the
    /// table at [`STREAM_EXPIRED_CODE`]. `status` is how the status is
    /// shown, e.g. `400 Bad Request`.
    pub(crate) fn from_response(code: u16, status: impl std::fmt::Display, body: &str) -> Self {
        let text = format!("status={}, body={}", status, body);
        if code == 429 {
            return HranaError::ServerBusy(text);
        }
        if code != 400 {
            return HranaError::Api(text);
        }
        let stream_expired = serde_json::from_str::<proto::Error>(body)
            .map(|e| e.code == STREAM_EXPIRED_CODE)
            .unwrap_or(false);
        if stream_expired {
            HranaError::StreamExpired(text)
        } else if INVALID_BATON_BODIES.contains(&body.trim()) {
            HranaError::InvalidBaton(text)
        } else {
            HranaError::Api(text)
        }
    }

    /// The server no longer has the stream the request was sent on, so the
    /// stream's baton is of no more use.
    pub(crate) fn is_stream_lost(&self) -> bool {
        matches!(
            self,
            HranaError::StreamExpired(_) | HranaError::InvalidBaton(_)
        )
    }

    /// Whether the request that failed with this error can be sent again
    /// without the risk of running a statement twice, given that the request
    /// opened its stream (it carried no baton).
    ///
    /// - The server was too busy to open the stream: nothing ran.
    /// - An HTTP/2 server said it did not process the request: nothing ran.
    /// - The request or its response was lost on the way: its statements may
    ///   have run, so only if they are all `read_only`.
    /// - Anything else, a request that timed out included: never.
    pub(crate) fn can_retry(&self, read_only: bool) -> bool {
        match self {
            HranaError::ServerBusy(_) | HranaError::NotProcessed(_) => true,
            HranaError::Http(_) => read_only,
            _ => false,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CursorResponseError {
    #[error("cursor step {actual} arrived before step {expected} end message")]
    NotClosed { expected: u32, actual: u32 },
    #[error("error at step {step}: {error}")]
    StepError { step: u32, error: Error },
    #[error("cursor stream ended prematurely")]
    CursorClosed,
    #[error("cursor hasn't fetched any rows yet")]
    NoRowsFetched,
    #[error("{0}")]
    Other(String),
}

pub struct Statement<T>
where
    T: HttpSend,
{
    stream: HranaStream<T>,
    /// What the statement does to a transaction. Where it runs is decided
    /// each time it runs: see [`Statement::close_stream`].
    kind: StmtKind,
    inner: Stmt,
    cols: Vec<String>,
}

impl<T> Statement<T>
where
    T: HttpSend + Send + Sync + 'static,
{
    pub(crate) async fn new(
        stream: HranaStream<T>,
        sql: String,
        want_rows: bool,
    ) -> crate::Result<Self> {
        // Outside a transaction this is a request on a stream of its own.
        let desc = stream.describe(&sql).await?;

        let cols: Vec<_> = desc.cols.into_iter().map(|col| col.name).collect();

        // in SQLite when a multiple statements are glued together into one string, only the first one is
        // executed and then a handle to continue execution is returned. However Hrana API doesn't allow
        // passing multi-statement strings, so we just pick first one.
        let mut parse = crate::parser::Statement::parse(&sql);
        match parse.next() {
            None => Err(crate::Error::Misuse(
                "no SQL statement provided".to_string(),
            )),
            Some(Err(e)) => Err(e),
            Some(Ok(stmt)) => {
                let inner = Stmt::new(stmt.stmt, want_rows);
                Ok(Statement {
                    stream,
                    kind: stmt.kind,
                    inner,
                    cols,
                })
            }
        }
    }

    /// Whether running the statement now also closes the stream: outside a
    /// transaction, and when the statement ends one. Then, outside a
    /// transaction, it runs on a stream of its own.
    ///
    /// The connection may have begun or ended a transaction since the
    /// statement was prepared, so this is asked on every run. Decided at
    /// `prepare`, a statement prepared before `BEGIN` closed the
    /// transaction's stream when run inside it, which rolled the
    /// transaction back.
    fn close_stream(&self) -> crate::Result<bool> {
        if self.kind == StmtKind::TxnEnd {
            self.stream.end_lost_transaction()?;
        }
        Ok(self.stream.closes_stream(self.kind))
    }

    /// The statement only reads: outside a transaction it can be sent again
    /// if the request is lost on the way.
    fn read_only(&self) -> bool {
        self.kind == StmtKind::Read
    }

    async fn result(&self, params: &Params) -> crate::Result<proto::StmtResult> {
        let mut stmt = self.inner.clone();
        bind_params(params.clone(), &mut stmt);
        let close_stream = self.close_stream()?;
        let result = self
            .stream
            .execute_with(stmt, close_stream, self.read_only())
            .await?;
        Ok(result)
    }

    pub async fn execute(&self, params: &Params) -> crate::Result<usize> {
        let result = self.result(params).await?;
        Ok(result.affected_row_count as usize)
    }

    pub async fn run(&self, params: &Params) -> crate::Result<()> {
        self.result(params).await?;
        Ok(())
    }

    /// The rows, read from the server as they are asked for. For the wasm
    /// client, which has no TCP connection to lose to rows left unread.
    #[cfg_attr(not(feature = "wasm"), allow(dead_code))]
    pub(crate) async fn query_raw(
        &self,
        params: &Params,
    ) -> crate::Result<HranaRows<T::Stream, T>> {
        let mut stmt = self.inner.clone();
        bind_params(params.clone(), &mut stmt);

        let cursor = self.stream.cursor(Batch::single(stmt)).await?;
        let rows = HranaRows::from_cursor(cursor, self.stream.clone()).await?;

        Ok(rows)
    }
}

impl<T> Statement<T>
where
    T: HttpSend + Send + Sync + 'static,
    <T as HttpSend>::Stream: Send + Sync + 'static,
{
    /// The rows arrive whole in the response: outside a transaction from a
    /// request on a stream of its own, inside one from a request on the
    /// transaction's stream.
    ///
    /// Never a cursor: its response is only read as far as the rows are, and
    /// a caller that stops before the last row leaves the rest unread, which
    /// costs the TCP connection the response is on.
    pub async fn query(&self, params: &Params) -> crate::Result<super::Rows> {
        let result = self.result(params).await?;
        Ok(super::Rows::new(BufferedRows::new(result)))
    }
}

pub struct HranaRows<S, T: HttpSend> {
    cursor_step: OwnedCursorStep<S>,
    column_types: Option<Vec<ValueType>>,
    /// The stream whose counters (`changes`) the rows update.
    stream: HranaStream<T>,
    /// The stream opened only to read these rows, if there is one. It is
    /// dropped, and with that closed on the server, at the last row or when
    /// the rows are dropped.
    own_stream: Option<HranaStream<T>>,
}

impl<T> HranaRows<T::Stream, T>
where
    T: HttpSend + Send + Sync + 'static,
{
    /// Runs `stmt` on a new stream and reads its rows from the server as they
    /// are asked for. The new stream is closed when the rows end or are
    /// dropped; the counters of `stream` are the ones updated.
    ///
    /// `read_only`: the statement only reads, so the request can be sent
    /// again if it is lost on the way.
    pub(crate) async fn open_on_own_stream(
        stream: &HranaStream<T>,
        stmt: Stmt,
        read_only: bool,
    ) -> Result<Self> {
        let own_stream = stream.sibling();
        // If this fails, dropping `own_stream` closes what was opened.
        let cursor = own_stream
            .first_cursor(Batch::single(stmt), read_only)
            .await?;
        let mut rows = Self::from_cursor(cursor, stream.clone()).await?;
        rows.own_stream = Some(own_stream);
        Ok(rows)
    }

    /// Runs `stmt` on `stream`, the stream of a transaction, and reads its
    /// rows from the server as they are asked for.
    pub(crate) async fn open_in_transaction(stream: &HranaStream<T>, stmt: Stmt) -> Result<Self> {
        let cursor = stream.cursor(Batch::single(stmt)).await?;
        Self::from_cursor(cursor, stream.clone()).await
    }
}

impl<S, T> HranaRows<S, T>
where
    T: HttpSend + Send + Sync + 'static,
    S: Stream<Item = std::io::Result<Bytes>> + Unpin,
{
    async fn from_cursor(cursor: Cursor<S>, stream: HranaStream<T>) -> Result<Self> {
        let cursor_step = cursor.next_step_owned().await?;
        Ok(HranaRows {
            cursor_step,
            column_types: None,
            stream,
            own_stream: None,
        })
    }

    pub async fn next(&mut self) -> crate::Result<Option<super::Row>> {
        let row = match self.cursor_step.next().await {
            Some(Ok(row)) => row,
            Some(Err(e)) => return Err(crate::Error::Hrana(Box::new(e))),
            None => {
                self.stream
                    .inner
                    .affected_row_count
                    .store(self.cursor_step.affected_rows().into(), Ordering::SeqCst);
                // The response is read to its end: close the stream now.
                self.own_stream.take();
                return Ok(None);
            }
        };

        if self.column_types.is_none() {
            self.init_column_types(&row);
        }

        Ok(Some(super::Row {
            inner: Box::new(row),
        }))
    }

    fn init_column_types(&mut self, row: &Row) {
        self.column_types = Some(row.inner.iter().map(value_type).collect());
    }

    pub fn column_count(&self) -> i32 {
        self.cursor_step.cols().len() as i32
    }

    pub fn column_name(&self, idx: i32) -> Option<&str> {
        self.cursor_step
            .cols()
            .get(idx as usize)
            .and_then(|c| c.name.as_ref())
            .map(|s| s.as_str())
    }
}

#[async_trait::async_trait]
impl<S, T> RowsInner for HranaRows<S, T>
where
    T: HttpSend + Send + Sync + 'static,
    S: Stream<Item = std::io::Result<Bytes>> + Send + Sync + Unpin,
{
    async fn next(&mut self) -> crate::Result<Option<super::Row>> {
        self.next().await
    }
}

impl<S, T> ColumnsInner for HranaRows<S, T>
where
    T: HttpSend + Send + Sync + 'static,
    S: Stream<Item = std::io::Result<Bytes>> + Send + Sync + Unpin,
{
    fn column_count(&self) -> i32 {
        self.column_count()
    }

    fn column_name(&self, idx: i32) -> Option<&str> {
        self.column_name(idx)
    }

    fn column_type(&self, idx: i32) -> crate::Result<ValueType> {
        if let Some(col_types) = &self.column_types {
            if let Some(t) = col_types.get(idx as usize) {
                Ok(*t)
            } else {
                Err(crate::Error::ColumnNotFound(idx))
            }
        } else {
            Err(crate::Error::Hrana(Box::new(HranaError::CursorError(
                CursorResponseError::NoRowsFetched,
            ))))
        }
    }
}

#[derive(Debug)]
pub struct Row {
    cols: Arc<[Col]>,
    inner: Vec<proto::Value>,
}

impl Row {
    pub(super) fn new(cols: Arc<[Col]>, inner: Vec<proto::Value>) -> Self {
        Row { cols, inner }
    }
}

impl RowInner for Row {
    fn column_value(&self, idx: i32) -> crate::Result<crate::Value> {
        let v = self.inner.get(idx as usize).cloned().unwrap();
        Ok(into_value2(v))
    }

    fn column_str(&self, idx: i32) -> crate::Result<&str> {
        if let Some(value) = self.inner.get(idx as usize) {
            if let proto::Value::Text { value } = value {
                Ok(value)
            } else {
                Err(crate::Error::InvalidColumnType)
            }
        } else {
            Err(crate::Error::ColumnNotFound(idx))
        }
    }
}

impl ColumnsInner for Row {
    fn column_name(&self, idx: i32) -> Option<&str> {
        self.cols
            .get(idx as usize)
            .and_then(|c| c.name.as_ref())
            .map(|s| s.as_str())
    }

    fn column_type(&self, idx: i32) -> crate::Result<ValueType> {
        if let Some(value) = self.inner.get(idx as usize) {
            Ok(match value {
                proto::Value::Null => ValueType::Null,
                proto::Value::Integer { value: _ } => ValueType::Integer,
                proto::Value::Float { value: _ } => ValueType::Real,
                proto::Value::Text { value: _ } => ValueType::Text,
                proto::Value::Blob { value: _ } => ValueType::Blob,
                proto::Value::None => return Err(crate::Error::InvalidColumnType),
            })
        } else {
            Err(crate::Error::ColumnNotFound(idx))
        }
    }

    fn column_count(&self) -> i32 {
        self.cols.len() as i32
    }
}

pub(super) fn bind_params(params: Params, stmt: &mut Stmt) {
    match params {
        Params::None => {}
        Params::Positional(values) => {
            for value in values {
                stmt.bind(into_value(value));
            }
        }
        Params::Named(values) => {
            for (name, value) in values {
                stmt.bind_named(name, into_value(value));
            }
        }
    }
}

fn into_value(value: crate::Value) -> proto::Value {
    match value {
        crate::Value::Null => proto::Value::Null,
        crate::Value::Integer(value) => proto::Value::Integer { value },
        crate::Value::Real(value) => proto::Value::Float { value },
        crate::Value::Text(value) => proto::Value::Text {
            value: value.into(),
        },
        crate::Value::Blob(value) => proto::Value::Blob {
            value: value.into(),
        },
    }
}

fn into_value2(value: proto::Value) -> crate::Value {
    match value {
        proto::Value::Null | proto::Value::None => crate::Value::Null,
        proto::Value::Integer { value } => crate::Value::Integer(value),
        proto::Value::Float { value } => crate::Value::Real(value),
        proto::Value::Text { value } => crate::Value::Text(value.to_string()),
        proto::Value::Blob { value } => crate::Value::Blob(value.into()),
    }
}

pub(crate) fn unwrap_err(batch_res: &BatchResult) -> crate::Result<()> {
    batch_res
        .step_errors
        .iter()
        .find_map(|e| e.clone())
        .map(|e| Err(crate::Error::Hrana(Box::new(HranaError::Api(e.message)))))
        .unwrap_or(Ok(()))
}

/// The rows of a statement that arrived whole in its response.
///
/// Like [`HranaRows`], the type of a column is the type of its value in the
/// first row, known once a row was fetched.
struct BufferedRows {
    cols: Arc<[Col]>,
    rows: VecDeque<libsql_hrana::proto::Row>,
    column_types: Option<Vec<ValueType>>,
}

impl BufferedRows {
    pub(crate) fn new(stmt: StmtResult) -> Self {
        Self {
            rows: stmt.rows.into(),
            cols: stmt.cols.into(),
            column_types: None,
        }
    }
}

#[async_trait::async_trait]
impl RowsInner for BufferedRows {
    async fn next(&mut self) -> crate::Result<Option<super::Row>> {
        let Some(row) = self.rows.pop_front() else {
            return Ok(None);
        };
        if self.column_types.is_none() {
            self.column_types = Some(row.values.iter().map(value_type).collect());
        }
        let row = Row::new(self.cols.clone(), row.values);

        Ok(Some(super::Row {
            inner: Box::new(row),
        }))
    }
}

impl ColumnsInner for BufferedRows {
    fn column_count(&self) -> i32 {
        self.cols.len() as i32
    }

    fn column_name(&self, idx: i32) -> Option<&str> {
        self.cols
            .get(idx as usize)
            .and_then(|c| c.name.as_ref())
            .map(|s| s.as_str())
    }

    fn column_type(&self, idx: i32) -> crate::Result<ValueType> {
        match &self.column_types {
            Some(types) => types
                .get(idx as usize)
                .copied()
                .ok_or(crate::Error::ColumnNotFound(idx)),
            None => Err(crate::Error::Hrana(Box::new(HranaError::CursorError(
                CursorResponseError::NoRowsFetched,
            )))),
        }
    }
}

fn value_type(value: &proto::Value) -> ValueType {
    match value {
        proto::Value::Null | proto::Value::None => ValueType::Null,
        proto::Value::Integer { value: _ } => ValueType::Integer,
        proto::Value::Float { value: _ } => ValueType::Real,
        proto::Value::Text { value: _ } => ValueType::Text,
        proto::Value::Blob { value: _ } => ValueType::Blob,
    }
}

struct StmtResultRows {
    cols: Arc<[Col]>,
    rows: VecDeque<libsql_hrana::proto::Row>,
}

impl StmtResultRows {
    pub(crate) fn new(stmt: StmtResult) -> Self {
        Self {
            rows: stmt.rows.into(),
            cols: stmt.cols.into(),
        }
    }
}

#[async_trait::async_trait]
impl RowsInner for StmtResultRows {
    async fn next(&mut self) -> crate::Result<Option<super::Row>> {
        let Some(row) = self.rows.pop_front() else {
            return Ok(None);
        };
        let row = Row::new(self.cols.clone(), row.values);

        Ok(Some(super::Row {
            inner: Box::new(row),
        }))
    }
}

impl ColumnsInner for StmtResultRows {
    fn column_count(&self) -> i32 {
        self.cols.len() as i32
    }

    fn column_name(&self, idx: i32) -> Option<&str> {
        self.cols
            .get(idx as usize)
            .and_then(|r| r.name.as_ref())
            .map(|n| n.as_str())
    }

    fn column_type(&self, idx: i32) -> crate::Result<ValueType> {
        self.cols
            .get(idx as usize)
            .and_then(|r| r.decltype.as_ref())
            .ok_or(crate::Error::InvalidColumnType)
            .and_then(|v| v.parse().map_err(|_| crate::Error::InvalidColumnType))
    }
}

#[cfg(test)]
mod test {
    use super::fake::{
        autocommit, batch, close, cursor, describe, execute, pipeline, FakeSender,
    };
    use super::transaction::HttpTransaction;
    use crate::TransactionBehavior;
    use super::stream::HranaStream;
    use super::{HranaError, HranaRows, Statement};
    use crate::params::Params;
    use crate::{Value, ValueType};
    use libsql_hrana::proto::{Batch, Stmt};

    fn stream(sender: &FakeSender) -> HranaStream<FakeSender> {
        HranaStream::open(
            sender.clone(),
            "http://db/v3/pipeline".into(),
            "http://db/v3/cursor".into(),
            "".into(),
        )
    }

    /// A cursor's response is read only as far as the rows are, so a caller
    /// that stops early would leave the TCP connection unusable.
    #[tokio::test]
    async fn a_prepared_query_inside_a_transaction_uses_no_cursor() {
        let sender = FakeSender::default();
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .respond(pipeline(Some("b2"), [describe()]))
            .respond(pipeline(Some("b3"), [batch(), autocommit(false)]));
        let stream = stream(&sender);
        stream
            .batch_inner(Batch::single(Stmt::new("BEGIN", false)), false)
            .await
            .unwrap();
        let stmt = Statement::new(stream, "SELECT 1 AS x".to_string(), true)
            .await
            .unwrap();

        let mut rows = stmt.query(&Params::None).await.unwrap();

        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get_value(0).unwrap(), Value::Integer(1));
        let requests = sender.requests();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[2].baton(), Some("b2"));
        assert_eq!(requests[2].kinds(), ["batch", "get_autocommit"]);
        assert!(requests.iter().all(|request| !request.is_cursor()));
    }

    /// Decided at `prepare`, the statement closed the transaction's stream,
    /// which rolled the transaction back.
    #[tokio::test]
    async fn a_statement_prepared_before_a_transaction_runs_inside_it() {
        let sender = FakeSender::default();
        sender
            .respond(pipeline(None, [describe(), close()]))
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .respond(pipeline(Some("b2"), [batch(), autocommit(false)]))
            .respond(pipeline(Some("b3"), [batch(), autocommit(false)]))
            .respond(pipeline(Some("b4"), [batch(), autocommit(false)]));
        let stream = stream(&sender);
        let stmt = Statement::new(stream.clone(), "SELECT 1 AS x".to_string(), true)
            .await
            .unwrap();
        stream
            .batch_inner(Batch::single(Stmt::new("BEGIN", false)), false)
            .await
            .unwrap();

        stmt.query(&Params::None).await.unwrap();
        stmt.execute(&Params::None).await.unwrap();
        stmt.run(&Params::None).await.unwrap();

        let requests = sender.requests();
        for (request, baton) in requests[2..].iter().zip(["b1", "b2", "b3"]) {
            assert_eq!(request.baton(), Some(baton));
            assert_eq!(request.kinds(), ["batch", "get_autocommit"]);
        }
        assert!(!stream.is_autocommit());
    }

    #[tokio::test]
    async fn a_statement_prepared_inside_a_transaction_runs_outside_it_afterwards() {
        let sender = FakeSender::sharing(Some(2), true);
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .respond(pipeline(Some("b2"), [describe()]))
            .respond(pipeline(None, [execute(), autocommit(true), close()]))
            .respond(pipeline(None, [batch(), close()]));
        let mut tx = HttpTransaction::open(stream(&sender), TransactionBehavior::Deferred)
            .await
            .unwrap();
        let stmt = Statement::new(tx.stream().clone(), "SELECT 1 AS x".to_string(), true)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        stmt.query(&Params::None).await.unwrap();

        let requests = sender.requests();
        assert_eq!(requests[3].baton(), None);
        assert_eq!(requests[3].kinds(), ["batch", "close"]);
        let stats = sender.stats();
        assert_eq!((stats.in_flight, stats.open_transactions), (0, 0));
    }

    #[tokio::test]
    async fn a_prepared_query_outside_a_transaction_gets_its_rows_in_one_request() {
        let sender = FakeSender::default();
        sender
            .respond(pipeline(None, [describe(), close()]))
            .respond(pipeline(None, [batch(), close()]));
        let stmt = Statement::new(stream(&sender), "SELECT 1 AS x".to_string(), true)
            .await
            .unwrap();

        let mut rows = stmt.query(&Params::None).await.unwrap();

        assert_eq!(rows.column_count(), 1);
        assert_eq!(rows.column_name(0), Some("x"));
        // As with rows read from a cursor, the type is that of the value in
        // the first row.
        assert!(rows.column_type(0).is_err());
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get_value(0).unwrap(), Value::Integer(1));
        assert!(matches!(rows.column_type(0), Ok(ValueType::Integer)));
        assert!(rows.next().await.unwrap().is_none());

        let requests = sender.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].baton(), None);
        assert_eq!(requests[1].kinds(), ["batch", "close"]);
        assert!(!requests[1].is_cursor());
    }

    #[tokio::test]
    async fn streamed_rows_close_their_stream_at_the_last_row() {
        let sender = FakeSender::default();
        sender.respond(cursor(Some("c1"), 2));
        let stream = stream(&sender);

        let mut rows = HranaRows::open_on_own_stream(&stream, Stmt::new("SELECT x FROM t", true), true)
            .await
            .unwrap();
        assert!(rows.next().await.unwrap().is_some());
        assert!(rows.next().await.unwrap().is_some());
        assert_eq!(sender.requests().len(), 1, "still open while rows are read");

        assert!(rows.next().await.unwrap().is_none());

        let requests = sender.requests();
        assert!(requests[0].is_cursor());
        assert_eq!(requests[0].baton(), None);
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].baton(), Some("c1"));
        assert_eq!(requests[1].kinds(), ["close"]);
        assert!(requests[1].background);
        // Once: nothing more when the rows are dropped.
        drop(rows);
        assert_eq!(sender.requests().len(), 2);
    }

    #[tokio::test]
    async fn streamed_rows_close_their_stream_when_dropped_early() {
        let sender = FakeSender::default();
        sender.respond(cursor(Some("c1"), 2));
        let stream = stream(&sender);

        let mut rows = HranaRows::open_on_own_stream(&stream, Stmt::new("SELECT x FROM t", true), true)
            .await
            .unwrap();
        assert!(rows.next().await.unwrap().is_some());
        drop(rows);

        let requests = sender.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].baton(), Some("c1"));
        assert_eq!(requests[1].kinds(), ["close"]);
    }

    #[tokio::test]
    async fn streamed_rows_hold_a_slot_until_their_stream_is_closed() {
        let sender = FakeSender::sharing(Some(1), true);
        sender.respond(cursor(Some("c1"), 1));
        let stream = stream(&sender);

        let mut rows =
            HranaRows::open_on_own_stream(&stream, Stmt::new("SELECT x FROM t", true), true)
                .await
                .unwrap();
        assert!(rows.next().await.unwrap().is_some());
        assert_eq!(sender.stats().in_flight, 1);

        assert!(rows.next().await.unwrap().is_none());
        assert_eq!(sender.stats().in_flight, 0);
        // The cursor request, and the one that closed the stream.
        assert_eq!(sender.stats().requests, 2);
    }

    #[tokio::test]
    async fn opening_streamed_rows_is_retried_only_for_a_statement_that_reads() {
        let lost = || HranaError::Http("connection reset".to_string());

        let sender = FakeSender::sharing(None, true);
        sender.fail(lost()).respond(cursor(Some("c1"), 1));
        HranaRows::open_on_own_stream(&stream(&sender), Stmt::new("SELECT x FROM t", true), true)
            .await
            .unwrap();
        assert_eq!(sender.stats().retries, 1);

        let sender = FakeSender::sharing(None, true);
        sender.fail(lost());
        let returning = Stmt::new("DELETE FROM t RETURNING x", true);
        let err = HranaRows::open_on_own_stream(&stream(&sender), returning, false)
            .await
            .err()
            .unwrap();
        assert!(matches!(err, HranaError::Http(_)), "{err}");
        assert_eq!(sender.requests().len(), 1);
        assert_eq!(sender.stats().in_flight, 0);
    }

    #[tokio::test]
    async fn a_prepared_statement_is_retried_only_if_it_reads() {
        let lost = || HranaError::Http("connection reset".to_string());

        let sender = FakeSender::sharing(None, true);
        sender
            .respond(pipeline(None, [describe(), close()]))
            .fail(lost())
            .respond(pipeline(None, [batch(), close()]))
            .fail(lost())
            .respond(pipeline(None, [batch(), close()]));
        let select = Statement::new(stream(&sender), "SELECT 1 AS x".to_string(), true)
            .await
            .unwrap();
        select.query(&Params::None).await.unwrap();
        select.execute(&Params::None).await.unwrap();
        assert_eq!(sender.stats().retries, 2);

        let sender = FakeSender::sharing(None, true);
        sender
            .respond(pipeline(None, [describe(), close()]))
            .fail(lost())
            .fail(lost());
        let insert = Statement::new(stream(&sender), "INSERT INTO t VALUES (1)".to_string(), true)
            .await
            .unwrap();
        assert!(insert.execute(&Params::None).await.is_err());
        assert!(insert.query(&Params::None).await.is_err());
        assert_eq!(sender.stats().retries, 0);
        assert_eq!(sender.requests().len(), 3);
    }

    #[tokio::test]
    async fn streamed_rows_leave_the_connection_stream_alone() {
        let sender = FakeSender::default();
        sender
            .respond(cursor(Some("c1"), 1))
            .respond(pipeline(None, [batch(), close()]));
        let stream = stream(&sender);

        let _rows = HranaRows::open_on_own_stream(&stream, Stmt::new("SELECT x FROM t", true), true)
            .await
            .unwrap();
        // While the rows are open, another statement does not use (or wait
        // for) their stream.
        stream
            .execute_inner(Stmt::new("SELECT 1", false), true)
            .await
            .unwrap();

        assert_eq!(sender.requests()[1].baton(), None);
    }

    #[test]
    fn an_expired_stream_has_its_own_error() {
        let body = r#"{"message":"The stream has expired due to inactivity","code":"STREAM_EXPIRED"}"#;
        let err = HranaError::from_response(400, "400 Bad Request", body);
        assert!(matches!(err, HranaError::StreamExpired(_)), "{err}");
        assert!(err.is_stream_lost());
        // The text keeps the server's code, for callers that look for it.
        assert!(err.to_string().contains("STREAM_EXPIRED"));
    }

    #[test]
    fn a_baton_the_server_cannot_use_has_its_own_error() {
        for body in [
            "Received an invalid baton",
            "Received a baton that has already been used",
            "Stream for this baton was closed",
        ] {
            let err = HranaError::from_response(400, "400 Bad Request", body);
            assert!(matches!(err, HranaError::InvalidBaton(_)), "{err}");
            assert!(err.is_stream_lost());
        }
    }

    #[test]
    fn too_many_requests_has_its_own_error() {
        let body = r#"{"error":"Timed out while opening database connection"}"#;
        let err = HranaError::from_response(429, "429 Too Many Requests", body);
        assert!(matches!(err, HranaError::ServerBusy(_)), "{err}");
        assert!(err.to_string().contains("status=429 Too Many Requests"));
    }

    #[test]
    fn only_what_cannot_run_a_statement_twice_is_retried() {
        let busy = HranaError::ServerBusy(String::new());
        let lost = HranaError::Http(String::new());
        // The server opened no stream: nothing ran, whatever it was.
        assert!(busy.can_retry(false));
        assert!(busy.can_retry(true));
        // The request may have run: only if it changed nothing.
        assert!(lost.can_retry(true));
        assert!(!lost.can_retry(false));
        for other in [
            HranaError::Api(String::new()),
            HranaError::StreamExpired(String::new()),
            HranaError::InvalidBaton(String::new()),
            HranaError::StreamClosed(String::new()),
            HranaError::UnexpectedResponse(String::new()),
        ] {
            assert!(!other.can_retry(true), "{other}");
        }
    }

    #[test]
    fn other_responses_stay_api_errors() {
        for (code, status, body) in [
            (400, "400 Bad Request", "SQL string could not be parsed"),
            (400, "400 Bad Request", r#"{"message":"no such table","code":"SQLITE_ERROR"}"#),
            (500, "500 Internal Server Error", "Received an invalid baton"),
        ] {
            let err = HranaError::from_response(code, status, body);
            assert!(matches!(err, HranaError::Api(_)), "{err}");
            assert!(!err.is_stream_lost());
            assert_eq!(err.to_string(), format!("api error: `status={status}, body={body}`"));
        }
    }
}
