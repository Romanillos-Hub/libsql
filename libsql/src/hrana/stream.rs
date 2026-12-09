use crate::hrana::cursor::{Cursor, CursorReq};
use crate::hrana::proto::{Batch, BatchResult, DescribeResult, Stmt, StmtResult};
use crate::hrana::shared::{Shared, Slot, RETRY_BUSY_AFTER};
use crate::hrana::{CursorResponseError, HranaError, HttpSend, Result};
use crate::parser::StmtKind;
use bytes::{Bytes, BytesMut};
use futures::Stream;
use libsql_hrana::proto::{
    BatchStreamReq, CloseSqlStreamReq, CloseStreamReq, CloseStreamResp, DescribeStreamReq,
    GetAutocommitStreamReq, PipelineReqBody, PipelineRespBody, SequenceStreamReq,
    StoreSqlStreamReq, StreamRequest, StreamResponse, StreamResult,
};
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// How long `reset()`, and the request that closes a stream in the
/// background, wait for the server's answer at most.
pub(crate) const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

macro_rules! unexpected {
    ($value:ident) => {
        return Err(HranaError::UnexpectedResponse(format!(
            "Unexpected response from server: {:?}",
            $value
        )))
    };
}

pub type SqlId = i32;

/// A representation of Hrana HTTP stream. Since streams rely on sequential execution of requests,
/// it's realized internally as a mutex lock.
#[derive(Debug)]
pub struct HranaStream<T>
where
    T: HttpSend,
{
    pub inner: Arc<Inner<T>>,
}

impl<T> Clone for HranaStream<T>
where
    T: HttpSend,
{
    fn clone(&self) -> Self {
        HranaStream {
            inner: self.inner.clone(),
        }
    }
}

impl<T> HranaStream<T>
where
    T: HttpSend,
{
    pub(super) fn open(
        client: T,
        pipeline_url: Arc<str>,
        cursor_url: Arc<str>,
        auth_token: Arc<str>,
    ) -> Self {
        tracing::trace!("opening stream");
        let origin = Origin {
            shared: client.shared(),
            client,
            pipeline_url,
            cursor_url,
            auth_token,
        };
        let state = Arc::new(StreamState::default());
        HranaStream {
            inner: Arc::new(Inner {
                affected_row_count: AtomicU64::new(0),
                total_changes: AtomicU64::new(0),
                last_insert_rowid: AtomicI64::new(0),
                state: state.clone(),
                stream: Mutex::new(RawStream::new(&origin, state)),
                origin,
            }),
        }
    }

    /// A new stream to the same database. Nothing is sent until it is used.
    pub(super) fn sibling(&self) -> Self {
        let origin = &self.inner.origin;
        Self::open(
            origin.client.clone(),
            origin.pipeline_url.clone(),
            origin.cursor_url.clone(),
            origin.auth_token.clone(),
        )
    }

    /// A stream for one HTTP request that ends with `close`: the server opens
    /// the stream, runs the request and closes the stream, and keeps nothing.
    ///
    /// That is how statements outside a transaction run. Such a statement
    /// needs no state from the one before it, so there is no stream to keep
    /// alive, to find expired after 10 idle seconds, to lose in a server
    /// restart or to close afterwards, and statements sent through clones of
    /// one connection do not wait for each other.
    ///
    /// `read_only`: the request only reads, so it can be sent again if it or
    /// its response is lost on the way.
    fn one_shot(&self, read_only: bool) -> Result<RawStream<T>> {
        // Not for what is left of a transaction that the server lost.
        if self.inner.state.lost.load(Ordering::SeqCst) {
            return Err(transaction_lost());
        }
        let mut stream = RawStream::new(&self.inner.origin, Arc::new(StreamState::default()));
        stream.read_only = read_only;
        Ok(stream)
    }

    /// Whether a request that closes the stream can have a stream of its own:
    /// it can outside a transaction, where this stream holds nothing for it.
    ///
    /// Not while this stream is open on the server, though. Then the request
    /// goes on this stream, and closes it: a stream that statements pass by
    /// would stay open, and keep its place among the database's concurrent
    /// requests, for as long as the connection lives.
    pub(super) fn runs_one_shot(&self, close_stream: bool) -> bool {
        close_stream && self.is_autocommit() && !self.inner.state.open.load(Ordering::SeqCst)
    }

    /// Whether the request of a statement of this kind also closes the
    /// stream, as things are now: it does outside a transaction, and when
    /// the statement ends one.
    ///
    /// Asked when the statement runs, not when it is prepared: a statement
    /// prepared outside a transaction and run inside one must leave the
    /// transaction's stream open, and the other way round.
    pub(super) fn closes_stream(&self, kind: StmtKind) -> bool {
        let begins = matches!(kind, StmtKind::TxnBegin | StmtKind::TxnBeginReadOnly);
        let in_transaction = !self.is_autocommit() || begins;
        !in_transaction || matches!(kind, StmtKind::TxnEnd)
    }

    /// To call before a statement that ends a transaction (`COMMIT`,
    /// `ROLLBACK`). If the transaction was begun with `BEGIN` as a statement
    /// and the server lost its stream, this is where that ends: the
    /// statement fails, as the ones before it did, and the connection is
    /// back to running statements outside a transaction.
    ///
    /// A transaction opened with `Connection::transaction` has a stream of
    /// its own, which stays lost.
    pub(super) fn end_lost_transaction(&self) -> Result<()> {
        let state = &self.inner.state;
        if !state.transaction.load(Ordering::SeqCst) && state.lost.swap(false, Ordering::SeqCst) {
            state.is_autocommit.store(true, Ordering::SeqCst);
            return Err(transaction_lost());
        }
        Ok(())
    }

    /// Marks the stream as carrying a transaction opened with
    /// `Connection::transaction`. If the server then loses the stream, every
    /// later request on it fails instead of opening a new stream, where the
    /// rest of the transaction's statements would run and commit one by one.
    pub(super) fn mark_transaction(&self) {
        self.inner.state.transaction.store(true, Ordering::SeqCst);
    }

    /// Executes a final request and immediately closes current stream - all in one request
    /// Returns true if request was finalized correctly, false if stream was already closed.
    pub(super) async fn finalize(&mut self, req: StreamRequest) -> Result<bool> {
        let mut client = self.inner.stream.lock().await;
        client.check_not_lost()?;
        if client.baton.borrow().is_none() {
            tracing::trace!("baton not found - skipping finalize for {:?}", req);
            return Ok(false);
        }
        let (resp, is_autocommit) = client.finalize(req).await?;
        self.inner
            .state
            .is_autocommit
            .store(is_autocommit, Ordering::SeqCst);
        let (affected_row_count, last_insert_rowid) = if let StreamResponse::Execute(resp) = resp {
            (
                resp.result.affected_row_count,
                resp.result.last_insert_rowid.unwrap_or(0),
            )
        } else {
            (0, 0)
        };

        self.inner
            .total_changes
            .fetch_add(affected_row_count, Ordering::SeqCst);
        self.inner
            .affected_row_count
            .store(affected_row_count, Ordering::SeqCst);
        self.inner
            .last_insert_rowid
            .store(last_insert_rowid, Ordering::SeqCst);
        Ok(true)
    }

    pub(super) async fn execute_inner(&self, stmt: Stmt, close_stream: bool) -> Result<StmtResult> {
        self.execute_with(stmt, close_stream, false).await
    }

    /// `read_only`: see [`HranaStream::batch_with`].
    pub(super) async fn execute_with(
        &self,
        stmt: Stmt,
        close_stream: bool,
        read_only: bool,
    ) -> Result<StmtResult> {
        let mut batch_res = self
            .batch_with(Batch::single(stmt), close_stream, read_only)
            .await?;
        if let Some(Some(error)) = batch_res.step_errors.pop() {
            return Err(HranaError::StreamError(error));
        }
        if let Some(Some(resp)) = batch_res.step_results.pop() {
            Ok(resp)
        } else {
            Err(HranaError::CursorError(CursorResponseError::Other(
                "no result has been returned".to_string(),
            )))
        }
    }

    pub(crate) async fn batch_inner(
        &self,
        batch: Batch,
        close_stream: bool,
    ) -> Result<BatchResult> {
        self.batch_with(batch, close_stream, false).await
    }

    /// `read_only`: every statement of the batch only reads. Outside a
    /// transaction such a batch is sent again, once, if the request or its
    /// response is lost on the way; a batch that writes never is, because it
    /// may have run.
    pub(crate) async fn batch_with(
        &self,
        batch: Batch,
        close_stream: bool,
        read_only: bool,
    ) -> Result<BatchResult> {
        let (resp, get_autocommit) = if self.runs_one_shot(close_stream) {
            tracing::trace!("send Hrana SQL batch (on a stream of its own)");
            let [resp, _] = self
                .one_shot(read_only)?
                .send_requests([
                    StreamRequest::Batch(BatchStreamReq { batch }),
                    StreamRequest::Close(CloseStreamReq {}),
                ])
                .await?;
            (resp, None)
        } else if close_stream {
            let mut client = self.inner.stream.lock().await;
            tracing::trace!("send Hrana SQL batch (with closing the stream)");
            let [resp, get_autocommit, _] = client
                .send_requests([
                    StreamRequest::Batch(BatchStreamReq { batch }),
                    StreamRequest::GetAutocommit(GetAutocommitStreamReq {}),
                    StreamRequest::Close(CloseStreamReq {}),
                ])
                .await?;
            client.reset();
            (resp, Some(get_autocommit))
        } else {
            let mut client = self.inner.stream.lock().await;
            tracing::trace!("send Hrana SQL batch (leave the stream open)");
            let result = client
                .send_requests([
                    StreamRequest::Batch(BatchStreamReq { batch }),
                    StreamRequest::GetAutocommit(GetAutocommitStreamReq {}),
                ])
                .await;
            if let Ok([_, StreamResponse::GetAutocommit(r)]) = &result {
                self.inner
                    .state
                    .is_autocommit
                    .store(r.is_autocommit, Ordering::SeqCst);
            }
            if self.is_autocommit() {
                // The stream was to stay open for a transaction, and there
                // is none: `BEGIN` failed (the database was locked, say), or
                // the server rolled the transaction back.
                client.abandon();
            }
            let [resp, get_autocommit] = result?;
            (resp, Some(get_autocommit))
        };
        match get_autocommit {
            // A stream of its own was closed: this one is as it was.
            None => {}
            Some(StreamResponse::GetAutocommit(r)) => {
                self.inner
                    .state
                    .is_autocommit
                    .store(r.is_autocommit, Ordering::SeqCst);
            }
            Some(other) => unexpected!(other),
        };
        match resp {
            StreamResponse::Batch(resp) => {
                if let Some(Some(result)) = resp.result.step_results.last() {
                    self.inner
                        .affected_row_count
                        .store(result.affected_row_count, Ordering::SeqCst);
                    self.inner
                        .total_changes
                        .fetch_add(result.affected_row_count, Ordering::SeqCst);
                    if let Some(last_insert_rowid) = result.last_insert_rowid {
                        self.inner
                            .last_insert_rowid
                            .store(last_insert_rowid, Ordering::SeqCst);
                    }
                }
                Ok(resp.result)
            }
            other => unexpected!(other),
        }
    }

    pub async fn cursor(&self, batch: Batch) -> Result<Cursor<T::Stream>> {
        let mut client = self.inner.stream.lock().await;
        let cursor = client.open_cursor(batch).await?;
        Ok(cursor)
    }

    /// Opens a cursor as the first request of this stream, for a batch that
    /// only reads if `read_only`: then the request can be sent again if it is
    /// lost on the way.
    pub(super) async fn first_cursor(
        &self,
        batch: Batch,
        read_only: bool,
    ) -> Result<Cursor<T::Stream>> {
        let mut client = self.inner.stream.lock().await;
        client.read_only = read_only && client.baton.borrow().is_none();
        let cursor = client.open_cursor(batch).await;
        client.read_only = false;
        cursor
    }

    pub async fn store_sql(&self, sql: String) -> Result<StoredSql<T>> {
        let mut client = self.inner.stream.lock().await;
        let sql_id = client.next_sql_id();
        let resp = client
            .send(StreamRequest::StoreSql(StoreSqlStreamReq { sql, sql_id }))
            .await?;
        match resp {
            StreamResponse::StoreSql(_) => {
                drop(client);
                Ok(StoredSql::new(self.clone(), sql_id))
            }
            other => unexpected!(other),
        }
    }

    async fn close_sql(&self, sql_id: SqlId) -> Result<()> {
        let mut client = self.inner.stream.lock().await;
        let resp = client
            .send(StreamRequest::CloseSql(CloseSqlStreamReq { sql_id }))
            .await?;
        match resp {
            StreamResponse::CloseSql(_) => Ok(()),
            other => unexpected!(other),
        }
    }

    pub async fn describe<D: SqlDescriptor>(&self, descriptor: &D) -> Result<DescribeResult> {
        let description = descriptor.sql_description();
        // SQL stored on the server belongs to this stream; SQL text can be
        // described on any stream.
        let one_shot = matches!(description, SqlDescription::Sql(_)) && self.runs_one_shot(true);
        let req = match description {
            SqlDescription::Sql(sql) => DescribeStreamReq {
                sql: Some(sql),
                sql_id: None,
                replication_index: None,
            },
            SqlDescription::SqlId(sql_id) => DescribeStreamReq {
                sql: None,
                sql_id: Some(sql_id),
                replication_index: None,
            },
        };
        let resp = if one_shot {
            let [resp, _] = self
                .one_shot(true)?
                .send_requests([
                    StreamRequest::Describe(req),
                    StreamRequest::Close(CloseStreamReq {}),
                ])
                .await?;
            resp
        } else {
            let mut client = self.inner.stream.lock().await;
            client.send(StreamRequest::Describe(req)).await?
        };
        match resp {
            StreamResponse::Describe(resp) => Ok(resp.result),
            other => unexpected!(other),
        }
    }

    pub async fn sequence<D: SqlDescriptor>(&self, descriptor: &D) -> Result<()> {
        let mut client = self.inner.stream.lock().await;
        let req = match descriptor.sql_description() {
            SqlDescription::Sql(sql) => SequenceStreamReq {
                sql: Some(sql),
                sql_id: None,
                replication_index: None,
            },
            SqlDescription::SqlId(sql_id) => SequenceStreamReq {
                sql: None,
                sql_id: Some(sql_id),
                replication_index: None,
            },
        };
        let resp = client.send(StreamRequest::Sequence(req)).await?;
        match resp {
            StreamResponse::Sequence(_) => Ok(()),
            other => unexpected!(other),
        }
    }

    pub async fn get_autocommit(&self) -> Result<bool> {
        let mut client = self.inner.stream.lock().await;
        let resp = client
            .send(StreamRequest::GetAutocommit(GetAutocommitStreamReq {}))
            .await?;
        match resp {
            StreamResponse::GetAutocommit(resp) => Ok(resp.is_autocommit),
            other => unexpected!(other),
        }
    }

    pub fn affected_row_count(&self) -> u64 {
        self.inner.affected_row_count.load(Ordering::SeqCst)
    }

    pub fn total_changes(&self) -> u64 {
        self.inner.total_changes.load(Ordering::SeqCst)
    }

    pub fn last_insert_rowid(&self) -> i64 {
        self.inner.last_insert_rowid.load(Ordering::SeqCst)
    }

    pub fn is_autocommit(&self) -> bool {
        self.inner.state.is_autocommit.load(Ordering::SeqCst)
    }

    /// Closes the stream on the server, if it is open there, and forgets it.
    /// The next request opens a new stream.
    pub async fn reset(&self) {
        self.inner.stream.lock().await.close().await;
    }
}

#[derive(Debug)]
pub struct Inner<T>
where
    T: HttpSend,
{
    pub affected_row_count: AtomicU64,
    total_changes: AtomicU64,
    last_insert_rowid: AtomicI64,
    state: Arc<StreamState>,
    stream: Mutex<RawStream<T>>,
    origin: Origin<T>,
}

/// Where a stream's requests go: what it takes to open another stream to the
/// same database.
#[derive(Debug)]
struct Origin<T> {
    /// The limit, retry rule and counters of the database, if it has them.
    shared: Option<Arc<Shared>>,
    client: T,
    pipeline_url: Arc<str>,
    cursor_url: Arc<str>,
    auth_token: Arc<str>,
}

/// What a stream's handle and its [`RawStream`] both need to see.
#[derive(Debug)]
struct StreamState {
    is_autocommit: AtomicBool,
    /// The stream is open on the server: it has a baton.
    open: AtomicBool,
    /// The stream carries a transaction opened with `Connection::transaction`.
    transaction: AtomicBool,
    /// The stream was lost (the server expired or forgot it, or a request on
    /// it got no answer in time) while it carried a transaction. The
    /// transaction's remaining statements fail, instead of running one by
    /// one on a new stream, where each would be committed.
    lost: AtomicBool,
}

impl Default for StreamState {
    fn default() -> Self {
        StreamState {
            is_autocommit: AtomicBool::new(true),
            open: AtomicBool::new(false),
            transaction: AtomicBool::new(false),
            lost: AtomicBool::new(false),
        }
    }
}

fn transaction_lost() -> HranaError {
    HranaError::StreamClosed(
        "the server lost the transaction's stream, and rolled the transaction back".to_string(),
    )
}

#[derive(Debug)]
struct RawStream<T>
where
    T: HttpSend,
{
    client: T,
    baton: RefCell<Option<String>>,
    pipeline_url: Arc<str>,
    cursor_url: Arc<str>,
    auth_token: Arc<str>,
    sql_id_generator: RefCell<SqlId>,
    state: Arc<StreamState>,
    shared: Option<Arc<Shared>>,
    /// The stream's place among the database's concurrent requests, while
    /// the stream is open on the server between two requests: for the whole
    /// of a transaction. The request that opens the stream holds the place
    /// itself, see [`RawStream::slot_for_request`].
    slot: RefCell<Option<Slot>>,
    /// The requests of this stream only read.
    read_only: bool,
}

impl<T> RawStream<T>
where
    T: HttpSend,
{
    fn new(origin: &Origin<T>, state: Arc<StreamState>) -> Self {
        RawStream {
            client: origin.client.clone(),
            pipeline_url: origin.pipeline_url.clone(),
            cursor_url: origin.cursor_url.clone(),
            auth_token: origin.auth_token.clone(),
            sql_id_generator: RefCell::new(0),
            baton: RefCell::new(None),
            state,
            shared: origin.shared.clone(),
            slot: RefCell::new(None),
            read_only: false,
        }
    }

    /// Sends one HTTP request of the stream.
    ///
    /// The first request of a stream is sent a second time if the first try
    /// fails in a way that cannot have run its statements: see
    /// [`HranaError::can_retry`]. A request with a baton is not sent again:
    /// the server may have run it, and it has changed the baton if it did.
    /// Unless an HTTP/2 server said that it did not process the request
    /// ([`HranaError::NotProcessed`]): then the baton is as it was.
    async fn http(&mut self, url: Arc<str>, body: String) -> Result<T::Stream> {
        let opens_stream = self.baton.borrow().is_none();
        let Some(shared) = self.shared.clone() else {
            return self
                .client
                .http_send(url, self.auth_token.clone(), body)
                .await
                .inspect_err(|e| self.on_error(e));
        };

        let mut retried = false;
        let result = loop {
            shared.count_request();
            let result = self
                .client
                .http_send(url.clone(), self.auth_token.clone(), body.clone())
                .await;
            match &result {
                Err(e)
                    if !retried
                        && shared.retry()
                        && (matches!(e, HranaError::NotProcessed(_))
                            || (opens_stream && e.can_retry(self.read_only))) =>
                {
                    tracing::debug!("sending the request again after: {e}");
                    retried = true;
                    shared.count_retry();
                    // A server that has no room, or is going away, is given
                    // a moment.
                    if matches!(e, HranaError::ServerBusy(_) | HranaError::NotProcessed(_)) {
                        tokio::time::sleep(RETRY_BUSY_AFTER).await;
                    }
                }
                _ => break result,
            }
        };
        result.inspect_err(|e| self.on_error(e))
    }

    /// The place among the database's concurrent requests that the next
    /// request needs, waiting for one if the limit is reached. `None`: the
    /// stream is open and has its place already, or there are no places.
    ///
    /// The caller holds the place while the request is in flight, and hands
    /// it to [`RawStream::keep_slot`] afterwards. So a caller that gives up
    /// (its future is dropped: a timeout, a `select!`) gives the place back,
    /// instead of leaving it with a stream that never got a baton and that
    /// nothing would ever close.
    async fn slot_for_request(&mut self) -> Result<Option<Slot>> {
        let Some(shared) = self.shared.clone() else {
            return Ok(None);
        };
        let open = self.baton.borrow().is_some();
        let slot = self.slot.borrow_mut().take();
        match slot {
            Some(slot) if open => {
                *self.slot.borrow_mut() = Some(slot);
                Ok(None)
            }
            Some(slot) => Ok(Some(slot)),
            None => {
                let transaction = self.state.transaction.load(Ordering::SeqCst);
                Ok(Some(shared.acquire(transaction).await?))
            }
        }
    }

    /// After a request: the stream keeps the place if the request left it
    /// open on the server. Otherwise the place is given back: the stream was
    /// closed, or was never opened because its first request failed.
    fn keep_slot(&self, slot: Option<Slot>) {
        if self.baton.borrow().is_some() {
            if let Some(slot) = slot {
                *self.slot.borrow_mut() = Some(slot);
            }
        } else {
            self.slot.borrow_mut().take();
        }
    }

    /// How long a request may take, if the database sets a limit.
    fn request_timeout(&self) -> Option<Duration> {
        self.shared.as_ref().and_then(|shared| shared.request_timeout())
    }

    /// A request got no answer in `limit`. Whether the server ran it is not
    /// known, and neither is the stream's next baton, so the stream is of no
    /// more use: it is closed with the baton it had, in case the request
    /// never arrived, and a transaction on it is lost. If the request did
    /// arrive, or still does, that close is refused, and the stream stays
    /// on the server until it expires.
    fn timed_out(&mut self, limit: Duration) -> HranaError {
        tracing::debug!("no answer from the server in {limit:?}");
        self.close_in_background();
        self.stream_gone();
        HranaError::RequestTimeout(limit)
    }

    fn set_baton(&self, baton: String) {
        *self.baton.borrow_mut() = Some(baton);
        self.state.open.store(true, Ordering::SeqCst);
    }

    async fn send(&mut self, req: StreamRequest) -> Result<StreamResponse> {
        let [resp] = self.send_requests([req]).await?;
        Ok(resp)
    }

    /// The time limit covers the request up to the first lines of its
    /// response. The rows that follow are read at the caller's pace.
    pub async fn open_cursor(&mut self, batch: Batch) -> Result<Cursor<T::Stream>> {
        self.check_not_lost()?;
        let slot = self.slot_for_request().await?;
        let limit = self.request_timeout();
        let cursor = within(limit, self.open_cursor_inner(batch)).await;
        let cursor = match (cursor, limit) {
            (Some(cursor), _) => cursor,
            (None, limit) => Err(self.timed_out(limit.unwrap_or_default())),
        };
        self.keep_slot(slot);
        cursor
    }

    async fn open_cursor_inner(&mut self, batch: Batch) -> Result<Cursor<T::Stream>> {
        let msg = CursorReq {
            baton: self.baton.borrow().clone(),
            batch,
        };
        let body = serde_json::to_string(&msg).map_err(HranaError::Json)?;
        let stream = self.http(self.cursor_url.clone(), body).await?;
        let (cursor, mut response) = Cursor::open(stream).await?;
        if let Some(base_url) = response.base_url.take() {
            self.pipeline_url = Arc::from(format!("{base_url}/v3/pipeline"));
            self.cursor_url = Arc::from(format!("{base_url}/v3/cursor"));
        }
        match response.baton.take() {
            None => {
                tracing::trace!("client stream has been closed by the server");
                self.reset();
            } // stream has been closed by the server
            Some(baton) => {
                tracing::trace!("client stream has been assigned with baton: `{}`", baton);
                self.set_baton(baton)
            }
        }
        Ok(cursor)
    }

    /// The time limit covers the request and the whole of its response.
    async fn send_requests<const N: usize>(
        &mut self,
        requests: [StreamRequest; N],
    ) -> Result<[StreamResponse; N]> {
        self.check_not_lost()?;
        let slot = self.slot_for_request().await?;
        let limit = self.request_timeout();
        let responses = within(limit, self.send_requests_inner(requests)).await;
        let responses = match (responses, limit) {
            (Some(responses), _) => responses,
            (None, limit) => Err(self.timed_out(limit.unwrap_or_default())),
        };
        self.keep_slot(slot);
        responses
    }

    async fn send_requests_inner<const N: usize>(
        &mut self,
        requests: [StreamRequest; N],
    ) -> Result<[StreamResponse; N]> {
        tracing::trace!(
            "client stream sending {} requests with baton `{}`: {:?}",
            N,
            self.baton.borrow().as_deref().unwrap_or_default(),
            requests
        );
        let msg = PipelineReqBody {
            baton: self.baton.borrow().clone(),
            requests: Vec::from(requests),
        };
        let body = serde_json::to_string(&msg).map_err(HranaError::Json)?;
        let body = self.http(self.pipeline_url.clone(), body).await?;
        let body = stream_to_bytes(body).await?;
        let mut response: PipelineRespBody = serde_json::from_slice(&body)?;
        if let Some(base_url) = response.base_url.take() {
            let (pipeline_url, cursor_url) = parse_hrana_urls(&base_url);
            self.pipeline_url = pipeline_url;
            self.cursor_url = cursor_url;
        }
        match response.baton.take() {
            None => {
                tracing::trace!("client stream has been closed by the server");
                self.reset();
            } // stream has been closed by the server
            Some(baton) => {
                tracing::trace!("client stream has been assigned with baton: `{}`", baton);
                self.set_baton(baton)
            }
        }

        if response.results.is_empty() {
            Err(HranaError::UnexpectedResponse(format!(
                "Unexpected empty response from server: {:?}",
                response.results
            )))?;
        }
        if response.results.len() != N {
            // One with actual results, one closing the stream
            Err(HranaError::UnexpectedResponse(format!(
                "Unexpected multiple responses from server: {:?}",
                response.results
            )))?;
        }
        let mut responses = std::array::from_fn(|_| StreamResponse::Close(CloseStreamResp {}));
        for (i, result) in response.results.into_iter().enumerate() {
            match result {
                StreamResult::Ok { response } => responses[i] = response,
                StreamResult::Error { error } => return Err(HranaError::StreamError(error)),
                StreamResult::None => {}
            }
        }
        Ok(responses)
    }

    async fn finalize(&mut self, req: StreamRequest) -> Result<(StreamResponse, bool)> {
        let [resp, get_autocommit, _] = self
            .send_requests([
                req,
                StreamRequest::GetAutocommit(GetAutocommitStreamReq {}),
                StreamRequest::Close(CloseStreamReq {}),
            ])
            .await?;
        let is_autocommit = match get_autocommit {
            StreamResponse::GetAutocommit(resp) => resp.is_autocommit,
            other => {
                return Err(HranaError::UnexpectedResponse(format!(
                    "expected GetAutocommitResp but got {:?}",
                    other
                )))
            }
        };
        self.reset();
        Ok((resp, is_autocommit))
    }

    /// Tells the server to close the stream, which rolls back what is not
    /// committed on it, and forgets the baton whatever the answer.
    ///
    /// Forgetting the baton alone left the stream open on the server until it
    /// expired, about 10 seconds later, and each stream holds one of the
    /// server's database connections: enough forgotten streams and the server
    /// answers `429 Timed out while opening database connection`.
    ///
    /// Waits for the answer [`CLOSE_TIMEOUT`] at most, where the database
    /// limits how long requests take: the caller holds the stream's lock.
    async fn close(&mut self) {
        if self.baton.borrow().is_some() {
            let limit = self.request_timeout().map(|limit| limit.min(CLOSE_TIMEOUT));
            let closed = within(limit, self.send(StreamRequest::Close(CloseStreamReq {}))).await;
            match closed {
                Some(Ok(_)) => {}
                Some(Err(e)) => tracing::debug!("closing the client stream failed: {e}"),
                None => tracing::debug!("closing the client stream got no answer"),
            }
        }
        self.reset();
        if self.state.transaction.load(Ordering::SeqCst) {
            // The transaction went with the stream.
            self.state.lost.store(true, Ordering::SeqCst);
        } else {
            // So did one begun with `BEGIN` as a statement; the connection
            // starts afresh.
            self.state.is_autocommit.store(true, Ordering::SeqCst);
            self.state.lost.store(false, Ordering::SeqCst);
        }
    }

    /// Forgets the stream, without a word to the server.
    fn reset(&self) {
        if let Some(baton) = self.baton.borrow_mut().take() {
            tracing::trace!("closing client stream (baton: `{}`)", baton);
        }
        self.state.open.store(false, Ordering::SeqCst);
        *self.sql_id_generator.borrow_mut() = 0;
        self.slot.borrow_mut().take();
    }

    /// Tells the server to close the stream, if it is open, without waiting
    /// for the answer, and forgets it.
    ///
    /// The stream's place among the database's concurrent requests goes with
    /// the request and is given back when the server has answered it, so the
    /// places taken never count fewer streams than the server holds.
    fn close_in_background(&mut self) {
        let Some(baton) = self.baton.get_mut().take() else {
            return;
        };
        // only send a close request if stream was ever used to send the data
        tracing::trace!("closing client stream (baton: `{}`)", baton);
        let req = serde_json::to_string(&PipelineReqBody {
            baton: Some(baton),
            requests: vec![StreamRequest::Close(CloseStreamReq {})],
        })
        .unwrap();
        if let Some(shared) = &self.shared {
            shared.count_request();
        }
        let slot = self.slot.get_mut().take();
        self.client.clone().oneshot_holding(
            self.pipeline_url.clone(),
            self.auth_token.clone(),
            req,
            slot,
        );
        self.reset();
    }

    /// The stream holds nothing it was kept open for: closes it. If it was
    /// the stream of a `Connection::transaction`, that transaction is over.
    fn abandon(&mut self) {
        self.close_in_background();
        if self.state.transaction.load(Ordering::SeqCst) {
            self.state.lost.store(true, Ordering::SeqCst);
        }
    }

    /// The stream is of no more use. If it carried a transaction, opened
    /// with `Connection::transaction` or with `BEGIN` as a statement, the
    /// transaction's remaining statements must not run outside it: they fail
    /// until the transaction is ended. See
    /// [`HranaStream::end_lost_transaction`].
    fn stream_gone(&self) {
        self.reset();
        let in_transaction = self.state.transaction.load(Ordering::SeqCst)
            || !self.state.is_autocommit.load(Ordering::SeqCst);
        if in_transaction {
            self.state.lost.store(true, Ordering::SeqCst);
        }
    }

    /// Fails if the stream carried a transaction and the server lost it.
    fn check_not_lost(&self) -> Result<()> {
        if self.state.lost.load(Ordering::SeqCst) {
            return Err(transaction_lost());
        }
        Ok(())
    }

    /// When the server answers that it no longer has the stream, forgets the
    /// baton: it would only get the same answer again, for ever
    /// (tursodatabase/libsql#985). The next request then opens a new stream,
    /// unless this one carried a transaction: see [`RawStream::stream_gone`].
    fn on_error(&self, error: &HranaError) {
        if !error.is_stream_lost() {
            return;
        }
        tracing::debug!("the server lost the client stream: {error}");
        self.stream_gone();
    }

    fn next_sql_id(&mut self) -> SqlId {
        let mut gen = self.sql_id_generator.borrow_mut();
        *gen = gen.wrapping_add(1);
        *gen
    }
}

#[cfg(feature = "remote")]
impl<T> Drop for RawStream<T>
where
    T: HttpSend,
{
    fn drop(&mut self) {
        self.close_in_background();
    }
}

/// `future`, given up after `limit` if there is one: then `None`.
async fn within<F: std::future::Future>(limit: Option<Duration>, future: F) -> Option<F::Output> {
    match limit {
        None => Some(future.await),
        Some(limit) => tokio::time::timeout(limit, future).await.ok(),
    }
}

pub(super) fn parse_hrana_urls(url: &str) -> (Arc<str>, Arc<str>) {
    let (mut base_url, query) = match url.rfind('?') {
        Some(i) => url.split_at(i),
        None => (url, ""),
    };
    if base_url.ends_with('/') {
        base_url = &base_url[0..(base_url.len() - 1)];
    }
    let pipeline_url = Arc::from(format!("{base_url}/v3/pipeline{query}"));
    let cursor_url = Arc::from(format!("{base_url}/v3/cursor{query}"));
    (pipeline_url, cursor_url)
}

async fn stream_to_bytes<S>(mut stream: S) -> Result<Bytes>
where
    S: Stream<Item = std::io::Result<Bytes>> + Unpin,
{
    use futures::StreamExt;

    let mut buf = BytesMut::new();
    while let Some(chunk) = stream.next().await {
        buf.extend_from_slice(&chunk.map_err(|e| HranaError::Http(e.to_string()))?);
    }
    Ok(buf.freeze())
}

#[derive(Debug, Clone)]
pub struct StoredSql<T>
where
    T: HttpSend,
{
    stream: HranaStream<T>,
    sql_id: SqlId,
}

impl<T> StoredSql<T>
where
    T: HttpSend,
{
    fn new(stream: HranaStream<T>, sql_id: SqlId) -> Self {
        StoredSql { stream, sql_id }
    }

    pub async fn describe(&self) -> Result<DescribeResult> {
        self.stream.describe(self).await
    }

    pub async fn execute(&self) -> Result<()> {
        self.stream.sequence(self).await
    }

    pub async fn close(self) -> Result<()> {
        self.stream.close_sql(self.sql_id).await
    }
}

/// Trait that allows to refer to stored SQL statements. Stored SQL is first send by
/// the prepared statements as raw string and can be cached on the server side in scope of
/// a current transaction using a number identifier. This identifier can be send in subsequent
/// calls in place of SQL string to reduce the size of a message.
pub trait SqlDescriptor {
    fn sql_description(&self) -> SqlDescription;
}

impl SqlDescriptor for String {
    fn sql_description(&self) -> SqlDescription {
        SqlDescription::Sql(self.clone())
    }
}

impl<T> SqlDescriptor for StoredSql<T>
where
    T: HttpSend,
{
    fn sql_description(&self) -> SqlDescription {
        SqlDescription::SqlId(self.sql_id)
    }
}

/// Enum used by stored SQL statements. It can refer to either fresh SQL statement text, or a
/// unique identifier assigned to that statement.
///
/// For the same statement executed many times over it's better to cache it first under [SqlId] key
/// and then re-execute it in subsequent calls using only identifier.
#[derive(Debug)]
pub enum SqlDescription {
    /// Non-cached SQL statement string.
    Sql(String),
    /// Key identifier of a SQL statement cached by the server. Key is valid only in
    /// the scope of current transaction/prepared statement, which sent a store SQL request.
    SqlId(SqlId),
}

#[cfg(test)]
mod test {
    use super::HranaStream;
    use crate::parser::StmtKind;
    use crate::hrana::fake::{
        autocommit, batch, batch_of, close, connection_lost, describe, execute, invalid_baton,
        pipeline, server_busy, stmt_result, stream_expired, FakeSender,
    };
    use crate::hrana::proto::{Batch, Stmt};
    use crate::hrana::transaction::HttpTransaction;
    use crate::hrana::HranaError;
    use crate::TransactionBehavior;

    fn stream(sender: &FakeSender) -> HranaStream<FakeSender> {
        HranaStream::open(
            sender.clone(),
            "http://db/v3/pipeline".into(),
            "http://db/v3/cursor".into(),
            "".into(),
        )
    }

    fn one(sql: &str) -> Batch {
        Batch::single(Stmt::new(sql, false))
    }

    #[tokio::test]
    async fn a_connection_stream_forgets_a_baton_the_server_lost() {
        for lost in [stream_expired, invalid_baton] {
            let sender = FakeSender::default();
            sender
                .respond(pipeline(Some("b1"), [autocommit(true)]))
                .fail(lost())
                .respond(pipeline(None, [batch(), close()]));
            let stream = stream(&sender);

            // Open, with no transaction on it.
            assert!(stream.get_autocommit().await.unwrap());

            let err = stream.get_autocommit().await.unwrap_err();
            assert!(err.is_stream_lost(), "{err}");

            // Before, the stream kept the baton and failed for ever.
            stream.batch_inner(one("SELECT 1"), true).await.unwrap();

            let batons: Vec<_> = sender
                .requests()
                .iter()
                .map(|r| r.baton().map(str::to_string))
                .collect();
            assert_eq!(batons, [None, Some("b1".to_string()), None]);
        }
    }

    /// On a new stream the rest of the transaction's statements would run
    /// and be committed one by one.
    #[tokio::test]
    async fn a_transaction_begun_with_a_statement_fails_once_its_stream_is_lost() {
        for lost in [stream_expired, invalid_baton] {
            let sender = FakeSender::default();
            sender
                .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
                .fail(lost())
                .respond(pipeline(None, [batch(), close()]));
            let stream = stream(&sender);
            stream.batch_inner(one("BEGIN"), false).await.unwrap();

            let err = stream.batch_inner(one("INSERT"), false).await.unwrap_err();
            assert!(err.is_stream_lost(), "{err}");

            // Still in the transaction, as far as the caller's statements go.
            assert!(!stream.is_autocommit());
            assert!(!stream.closes_stream(StmtKind::Write));
            for _ in 0..2 {
                let err = stream.batch_inner(one("INSERT"), false).await.unwrap_err();
                assert!(matches!(err, HranaError::StreamClosed(_)), "{err}");
            }
            assert_eq!(sender.requests().len(), 2, "nothing more was sent");

            // `COMMIT` or `ROLLBACK` fails too, and ends it.
            let err = stream.end_lost_transaction().unwrap_err();
            assert!(matches!(err, HranaError::StreamClosed(_)), "{err}");
            assert!(stream.is_autocommit());
            stream.end_lost_transaction().unwrap();
            stream.batch_inner(one("INSERT"), true).await.unwrap();
            assert_eq!(sender.requests()[2].baton(), None);
        }
    }

    #[tokio::test]
    async fn reset_ends_a_lost_transaction_begun_with_a_statement() {
        let sender = FakeSender::default();
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .fail(stream_expired())
            .respond(pipeline(None, [batch(), close()]));
        let stream = stream(&sender);
        stream.batch_inner(one("BEGIN"), false).await.unwrap();
        stream.batch_inner(one("INSERT"), false).await.unwrap_err();

        stream.reset().await;

        assert!(stream.is_autocommit());
        stream.batch_inner(one("INSERT"), true).await.unwrap();
    }

    /// `BEGIN IMMEDIATE` on a locked database: the request is answered, the
    /// stream is open, and there is no transaction to keep it open for.
    #[tokio::test]
    async fn a_stream_left_open_without_a_transaction_is_closed() {
        let sender = FakeSender::sharing(Some(1), true);
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(true)]))
            .respond(pipeline(None, [batch(), close()]));
        let stream = stream(&sender);

        stream
            .batch_inner(one("BEGIN IMMEDIATE"), false)
            .await
            .unwrap();

        let requests = sender.requests();
        assert_eq!(requests.len(), 2);
        assert!(requests[1].background);
        assert_eq!(requests[1].baton(), Some("b1"));
        assert_eq!(requests[1].kinds(), ["close"]);
        // Its place is free for the next statement.
        assert_eq!(sender.stats().in_flight, 0);
        stream.batch_inner(one("SELECT 1"), true).await.unwrap();
        assert_eq!(sender.requests()[2].baton(), None);
    }

    /// A stream open outside a transaction, which the one-shot statements
    /// would pass by: it would keep its place for as long as the connection
    /// lives.
    #[tokio::test]
    async fn a_statement_outside_a_transaction_closes_the_stream_it_finds_open() {
        let sender = FakeSender::sharing(Some(1), true);
        sender
            .respond(pipeline(Some("b1"), [autocommit(true)]))
            .respond(pipeline(None, [batch(), autocommit(true), close()]))
            .respond(pipeline(None, [batch(), close()]));
        let stream = stream(&sender);
        stream.get_autocommit().await.unwrap();
        assert_eq!(sender.stats().in_flight, 1);
        assert!(!stream.runs_one_shot(true));

        stream.batch_inner(one("SELECT 1"), true).await.unwrap();

        let requests = sender.requests();
        assert_eq!(requests[1].baton(), Some("b1"));
        assert_eq!(requests[1].kinds(), ["batch", "get_autocommit", "close"]);
        assert_eq!(sender.stats().in_flight, 0);
        // And the next one is on a stream of its own again.
        assert!(stream.runs_one_shot(true));
        stream.batch_inner(one("SELECT 1"), true).await.unwrap();
        assert_eq!(sender.requests()[2].kinds(), ["batch", "close"]);
    }

    /// A caller that gives up on a request (a timeout around it, `select!`)
    /// drops its future. The place the request took must not stay with a
    /// stream that got no baton: nothing would ever close it.
    #[tokio::test]
    async fn a_request_that_is_given_up_gives_its_slot_back() {
        let sender = FakeSender::sharing(Some(1), true);
        sender
            .hang()
            .hang()
            .respond(pipeline(None, [batch(), close()]));
        let stream = stream(&sender);
        let give_up_after = std::time::Duration::from_millis(10);

        // On the connection's own stream, and on a stream of its own.
        for (sql, close) in [("BEGIN", false), ("SELECT 1", true)] {
            let request = stream.batch_inner(one(sql), close);
            assert!(tokio::time::timeout(give_up_after, request).await.is_err());
            assert_eq!(sender.stats().in_flight, 0, "{sql}");
        }

        // With one place, this would wait and fail otherwise.
        stream.batch_inner(one("SELECT 1"), true).await.unwrap();
    }

    #[tokio::test]
    async fn a_request_the_server_does_not_answer_fails_and_is_not_sent_again() {
        let limit = std::time::Duration::from_millis(20);
        let sender = FakeSender::sharing_with_request_timeout(Some(1), limit);
        sender.hang().respond(pipeline(None, [batch(), close()]));
        let stream = stream(&sender);

        // A statement that only reads: even that one. The server may be
        // about to answer, and a second request would wait as long again.
        let err = stream
            .batch_with(one("SELECT 1"), true, true)
            .await
            .unwrap_err();

        assert!(matches!(err, HranaError::RequestTimeout(l) if l == limit), "{err}");
        let stats = sender.stats();
        assert_eq!((stats.requests, stats.retries, stats.in_flight), (1, 0, 0));
        stream.batch_inner(one("SELECT 1"), true).await.unwrap();
    }

    #[tokio::test]
    async fn a_transaction_whose_request_got_no_answer_is_lost_and_closed() {
        let limit = std::time::Duration::from_millis(20);
        let sender = FakeSender::sharing_with_request_timeout(Some(1), limit);
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .hang();
        let mut tx = HttpTransaction::open(stream(&sender), TransactionBehavior::Deferred)
            .await
            .unwrap();

        let insert = || Stmt::new("INSERT", false);
        let err = tx.stream().execute_inner(insert(), false).await.unwrap_err();
        assert!(matches!(err, HranaError::RequestTimeout(_)), "{err}");

        // The server is told to close the stream, with the baton the
        // request had: if the request never arrived, that rolls back.
        let requests = sender.requests();
        assert_eq!(requests.len(), 3);
        assert!(requests[2].background);
        assert_eq!(requests[2].baton(), Some("b1"));
        assert_eq!(requests[2].kinds(), ["close"]);
        // The baton after the request is not known: nothing more is sent.
        let err = tx.stream().execute_inner(insert(), false).await.unwrap_err();
        assert!(matches!(err, HranaError::StreamClosed(_)), "{err}");
        assert!(tx.commit().await.is_err());
        assert_eq!(sender.requests().len(), 3);
        let stats = sender.stats();
        assert_eq!((stats.in_flight, stats.open_transactions), (0, 0));
    }

    #[tokio::test]
    async fn reset_does_not_wait_long_for_the_server() {
        let limit = std::time::Duration::from_millis(20);
        let sender = FakeSender::sharing_with_request_timeout(Some(1), limit);
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .hang()
            .respond(pipeline(None, [batch(), close()]));
        let stream = stream(&sender);
        stream.batch_inner(one("BEGIN"), false).await.unwrap();

        stream.reset().await;

        assert!(stream.is_autocommit());
        assert_eq!(sender.stats().in_flight, 0);
        stream.batch_inner(one("SELECT 1"), true).await.unwrap();
    }

    #[tokio::test]
    async fn a_lost_transaction_is_not_carried_on_in_a_new_stream() {
        for lost in [stream_expired, invalid_baton] {
            let sender = FakeSender::default();
            sender
                .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
                .fail(lost());
            let mut tx = HttpTransaction::open(stream(&sender), TransactionBehavior::Deferred)
                .await
                .unwrap();

            let insert = || Stmt::new("INSERT", false);
            let err = tx.stream().execute_inner(insert(), false).await.unwrap_err();
            assert!(err.is_stream_lost(), "{err}");

            // No request goes out: on a new stream the statement would run,
            // and commit, outside the transaction.
            let err = tx.stream().execute_inner(insert(), false).await.unwrap_err();
            assert!(matches!(err, HranaError::StreamClosed(_)), "{err}");
            // Nor on a stream of its own.
            let err = tx.stream().execute_inner(insert(), true).await.unwrap_err();
            assert!(matches!(err, HranaError::StreamClosed(_)), "{err}");
            // Not `Ok`, as it was for a stream without a baton: nothing was
            // committed.
            let err = tx.commit().await.unwrap_err();
            assert!(matches!(err, HranaError::StreamClosed(_)), "{err}");
            let err = tx.rollback().await.unwrap_err();
            assert!(matches!(err, HranaError::StreamClosed(_)), "{err}");

            assert_eq!(sender.requests().len(), 2);
        }
    }

    #[tokio::test]
    async fn a_statement_outside_a_transaction_has_a_stream_of_its_own() {
        let sender = FakeSender::default();
        sender
            .respond(pipeline(None, [batch_of(stmt_result(3, Some(7))), close()]))
            .respond(pipeline(None, [batch_of(stmt_result(2, None)), close()]));
        let stream = stream(&sender);

        stream.batch_inner(one("INSERT"), true).await.unwrap();
        // The connection's counters are the ones updated.
        assert_eq!(stream.affected_row_count(), 3);
        assert_eq!(stream.last_insert_rowid(), 7);

        stream.batch_inner(one("UPDATE"), true).await.unwrap();
        assert_eq!(stream.affected_row_count(), 2);
        assert_eq!(stream.last_insert_rowid(), 7);
        assert_eq!(stream.total_changes(), 5);
        assert!(stream.is_autocommit());

        // Each one opens a stream and closes it in the same request, so
        // nothing is left on the server and nothing more is sent.
        let requests = sender.requests();
        assert_eq!(requests.len(), 2);
        for request in &requests {
            assert_eq!(request.baton(), None);
            assert_eq!(request.kinds(), ["batch", "close"]);
        }
    }

    #[tokio::test]
    async fn statements_of_a_transaction_stay_on_its_stream() {
        let sender = FakeSender::default();
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .respond(pipeline(Some("b2"), [batch(), autocommit(false)]))
            .respond(pipeline(None, [batch(), autocommit(true), close()]));
        let stream = stream(&sender);

        stream.batch_inner(one("BEGIN"), false).await.unwrap();
        stream.batch_inner(one("INSERT"), false).await.unwrap();
        stream.batch_inner(one("COMMIT"), true).await.unwrap();

        assert!(stream.is_autocommit());
        let requests = sender.requests();
        assert_eq!(requests[1].baton(), Some("b1"));
        assert_eq!(requests[2].baton(), Some("b2"));
        assert_eq!(requests[2].kinds(), ["batch", "get_autocommit", "close"]);
    }

    #[tokio::test]
    async fn describing_outside_a_transaction_leaves_no_stream() {
        let sender = FakeSender::default();
        sender.respond(pipeline(None, [describe(), close()]));
        let stream = stream(&sender);

        let described = stream.describe(&"SELECT 1 AS x".to_string()).await.unwrap();

        assert_eq!(described.cols[0].name, "x");
        let requests = sender.requests();
        assert_eq!(requests[0].baton(), None);
        assert_eq!(requests[0].kinds(), ["describe", "close"]);
    }

    #[tokio::test]
    async fn describing_inside_a_transaction_uses_its_stream() {
        let sender = FakeSender::default();
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .respond(pipeline(Some("b2"), [describe()]));
        let stream = stream(&sender);
        stream.batch_inner(one("BEGIN"), false).await.unwrap();

        stream.describe(&"SELECT 1 AS x".to_string()).await.unwrap();

        let requests = sender.requests();
        assert_eq!(requests[1].baton(), Some("b1"));
        assert_eq!(requests[1].kinds(), ["describe"]);
    }

    #[tokio::test]
    async fn a_statement_outside_a_transaction_holds_a_slot_for_its_request() {
        let sender = FakeSender::sharing(Some(1), true);
        sender
            .respond(pipeline(None, [batch(), close()]))
            .respond(pipeline(None, [describe(), close()]))
            .fail(HranaError::Api("status=500".to_string()))
            .respond(pipeline(None, [batch(), close()]));
        let stream = stream(&sender);

        // One slot is enough for any number of them, one after another, and
        // a request that fails gives its slot back too.
        stream.batch_inner(one("INSERT"), true).await.unwrap();
        stream.describe(&"SELECT 1".to_string()).await.unwrap();
        stream.batch_inner(one("INSERT"), true).await.unwrap_err();
        stream.batch_inner(one("INSERT"), true).await.unwrap();

        let stats = sender.stats();
        assert_eq!(stats.in_flight, 0);
        assert_eq!(stats.requests, 4);
        assert_eq!(stats.retries, 0);
    }

    #[tokio::test]
    async fn a_transaction_holds_a_slot_until_it_ends() {
        let sender = FakeSender::sharing(Some(1), true);
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .respond(pipeline(Some("b2"), [batch(), autocommit(false)]))
            .respond(pipeline(None, [execute(), autocommit(true), close()]))
            .respond(pipeline(None, [batch(), close()]));
        let conn = stream(&sender);
        let mut tx = HttpTransaction::open(conn.sibling(), TransactionBehavior::Deferred)
            .await
            .unwrap();
        tx.stream().batch_inner(one("INSERT"), false).await.unwrap();
        let stats = sender.stats();
        assert_eq!((stats.in_flight, stats.open_transactions), (1, 1));

        // Its stream is open on the server between its requests, so with a
        // limit of one, a statement outside it has to wait.
        let err = conn.batch_inner(one("SELECT 1"), true).await.unwrap_err();
        assert!(matches!(err, HranaError::AcquireTimeout(_, 1)), "{err}");
        assert_eq!(sender.requests().len(), 2, "and nothing is sent for it");

        tx.commit().await.unwrap();
        let stats = sender.stats();
        assert_eq!((stats.in_flight, stats.open_transactions), (0, 0));
        conn.batch_inner(one("SELECT 1"), true).await.unwrap();
    }

    #[tokio::test]
    async fn a_transaction_that_is_dropped_or_lost_gives_its_slot_back() {
        let sender = FakeSender::sharing(Some(1), true);
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .respond(pipeline(Some("b2"), [batch(), autocommit(false)]))
            .fail(stream_expired());

        let tx = HttpTransaction::open(stream(&sender), TransactionBehavior::Deferred)
            .await
            .unwrap();
        assert_eq!(sender.stats().open_transactions, 1);
        drop(tx);
        let stats = sender.stats();
        assert_eq!((stats.in_flight, stats.open_transactions), (0, 0));

        let tx = HttpTransaction::open(stream(&sender), TransactionBehavior::Deferred)
            .await
            .unwrap();
        tx.stream().batch_inner(one("INSERT"), false).await.unwrap_err();
        let stats = sender.stats();
        assert_eq!((stats.in_flight, stats.open_transactions), (0, 0));
    }

    #[tokio::test]
    async fn a_request_the_busy_server_refused_is_sent_once_more() {
        let sender = FakeSender::sharing(None, true);
        sender
            .fail(server_busy())
            .respond(pipeline(None, [batch(), close()]));
        let stream = stream(&sender);

        // Whatever the statement: the server opened no stream, so none of it
        // ran.
        stream.batch_inner(one("INSERT"), true).await.unwrap();

        let requests = sender.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].body, requests[1].body);
        assert_eq!(sender.stats().retries, 1);
        assert_eq!(sender.stats().requests, 2);
    }

    #[tokio::test]
    async fn a_request_is_sent_twice_at_most() {
        let sender = FakeSender::sharing(Some(1), true);
        sender.fail(server_busy()).fail(server_busy());
        let stream = stream(&sender);

        let err = stream.batch_inner(one("INSERT"), true).await.unwrap_err();

        assert!(matches!(err, HranaError::ServerBusy(_)), "{err}");
        assert_eq!(sender.requests().len(), 2);
        assert_eq!(sender.stats().in_flight, 0);
    }

    #[tokio::test]
    async fn the_begin_of_a_transaction_is_retried_but_nothing_after_it() {
        let sender = FakeSender::sharing(None, true);
        sender
            .fail(server_busy())
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .fail(server_busy());
        let tx = HttpTransaction::open(stream(&sender), TransactionBehavior::Deferred)
            .await
            .unwrap();
        assert_eq!(sender.stats().retries, 1);

        // With a baton the request may have run, and moved the baton on.
        let err = tx
            .stream()
            .batch_with(one("SELECT 1"), false, true)
            .await
            .unwrap_err();
        assert!(matches!(err, HranaError::ServerBusy(_)), "{err}");
        assert_eq!(sender.stats().retries, 1);

        let sender = FakeSender::sharing(None, true);
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .fail(connection_lost());
        let tx = HttpTransaction::open(stream(&sender), TransactionBehavior::Deferred)
            .await
            .unwrap();
        let err = tx
            .stream()
            .batch_with(one("SELECT 1"), false, true)
            .await
            .unwrap_err();
        assert!(matches!(err, HranaError::Http(_)), "{err}");
        assert_eq!(sender.stats().retries, 0);
    }

    #[tokio::test]
    async fn a_lost_request_is_sent_again_only_if_it_reads() {
        let sender = FakeSender::sharing(None, true);
        sender
            .fail(connection_lost())
            .respond(pipeline(None, [batch(), close()]))
            .fail(connection_lost())
            .respond(pipeline(None, [describe(), close()]));
        let stream = stream(&sender);
        stream
            .batch_with(one("SELECT 1"), true, true)
            .await
            .unwrap();
        stream.describe(&"SELECT 1".to_string()).await.unwrap();
        assert_eq!(sender.stats().retries, 2);

        // A write may have reached the server and run: sending it again
        // could run it twice.
        let sender = FakeSender::sharing(None, true);
        sender.fail(connection_lost());
        let stream = self::stream(&sender);
        let err = stream.batch_inner(one("INSERT"), true).await.unwrap_err();
        assert!(matches!(err, HranaError::Http(_)), "{err}");
        assert_eq!(sender.requests().len(), 1);
        assert_eq!(sender.stats().retries, 0);
    }

    #[tokio::test]
    async fn nothing_is_sent_again_when_retry_is_off() {
        for failure in [server_busy, connection_lost] {
            let sender = FakeSender::sharing(None, false);
            sender.fail(failure());
            let stream = stream(&sender);

            stream
                .batch_with(one("SELECT 1"), true, true)
                .await
                .unwrap_err();

            assert_eq!(sender.requests().len(), 1);
        }
    }

    #[tokio::test]
    async fn reset_closes_the_stream_on_the_server() {
        let sender = FakeSender::default();
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .respond(pipeline(None, [close()]))
            .respond(pipeline(None, [batch(), close()]));
        let stream = stream(&sender);
        stream.batch_inner(one("BEGIN"), false).await.unwrap();

        stream.reset().await;

        assert!(stream.is_autocommit());
        stream.batch_inner(one("SELECT 1"), true).await.unwrap();
        let requests = sender.requests();
        assert_eq!(requests[1].baton(), Some("b1"));
        assert_eq!(requests[1].kinds(), ["close"]);
        assert!(!requests[1].background);
        assert_eq!(requests[2].baton(), None);
    }

    #[tokio::test]
    async fn reset_sends_nothing_for_a_stream_that_is_not_open() {
        let sender = FakeSender::default();
        let stream = stream(&sender);

        stream.reset().await;

        assert!(sender.requests().is_empty());
    }

    #[tokio::test]
    async fn reset_forgets_the_stream_even_if_closing_it_fails() {
        let sender = FakeSender::default();
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .fail(HranaError::Http("connection reset".to_string()))
            .respond(pipeline(None, [batch(), close()]));
        let stream = stream(&sender);
        stream.batch_inner(one("BEGIN"), false).await.unwrap();

        stream.reset().await;

        stream.batch_inner(one("SELECT 1"), true).await.unwrap();
        assert_eq!(sender.requests()[2].baton(), None);
    }

    #[tokio::test]
    async fn reset_ends_a_transaction_for_good() {
        let sender = FakeSender::default();
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .respond(pipeline(None, [close()]));
        let mut tx = HttpTransaction::open(stream(&sender), TransactionBehavior::Deferred)
            .await
            .unwrap();

        tx.stream().reset().await;

        let err = tx.commit().await.unwrap_err();
        assert!(matches!(err, HranaError::StreamClosed(_)), "{err}");
        assert_eq!(sender.requests().len(), 2);
    }

    #[tokio::test]
    async fn a_transaction_commits_and_closes_its_stream_in_one_request() {
        let sender = FakeSender::default();
        sender
            .respond(pipeline(Some("b1"), [batch(), autocommit(false)]))
            .respond(pipeline(None, [execute(), autocommit(true), close()]));
        let mut tx = HttpTransaction::open(stream(&sender), TransactionBehavior::Deferred)
            .await
            .unwrap();

        tx.commit().await.unwrap();

        let requests = sender.requests();
        assert_eq!(requests.len(), 2, "nothing left to close in the background");
        assert_eq!(requests[1].baton(), Some("b1"));
        assert_eq!(requests[1].kinds(), ["execute", "get_autocommit", "close"]);
    }
}
