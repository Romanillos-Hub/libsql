use crate::connection::{BatchRows, Conn};
use crate::hrana::connection::HttpConnection;
use crate::hrana::shared::Shared;
use crate::hrana::proto::{Batch, Stmt};
use crate::hrana::stream::{HranaStream, CLOSE_TIMEOUT};
use crate::hrana::transaction::{HttpTransaction, TxScopeCounter};
use crate::hrana::{bind_params, unwrap_err, HranaError, HttpSend, Result};
use crate::params::Params;
use crate::parser::StmtKind;
use crate::transaction::Tx;
use crate::util::ConnectorService;
use crate::{Error, Rows, Statement};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{Stream, StreamExt, TryStreamExt};
use http::header::AUTHORIZATION;
use http::{HeaderValue, StatusCode};
use hyper::body::HttpBody;
use std::io::ErrorKind;
use std::sync::Arc;
use std::time::Duration;

use super::{BufferedRows, HranaRows, StmtResultRows};

pub type ByteStream = Box<dyn Stream<Item = std::io::Result<Bytes>> + Send + Sync + Unpin>;

/// Settings of the HTTP client that a remote database's connections share.
///
/// The default changes nothing: `hyper`'s connection pool settings, no limit
/// on concurrent requests, no retry.
#[derive(Clone, Debug, Default)]
pub(crate) struct HttpClientOptions {
    pub(crate) pool_idle_timeout: Option<Duration>,
    pub(crate) pool_max_idle_per_host: Option<usize>,
    /// `None` or `Some(0)`: no limit.
    pub(crate) max_concurrent_requests: Option<usize>,
    /// `None`: wait for ever.
    pub(crate) acquire_timeout: Option<Duration>,
    pub(crate) retry: bool,
    /// `None`: wait for ever.
    pub(crate) request_timeout: Option<Duration>,
}

impl HttpClientOptions {
    pub(crate) const DEFAULT_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(20);
    pub(crate) const DEFAULT_MAX_CONCURRENT_REQUESTS: usize = 16;
    pub(crate) const DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);
    pub(crate) const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

    /// What a remote `Database` uses unless its builder says otherwise.
    pub(crate) fn remote() -> Self {
        HttpClientOptions {
            pool_idle_timeout: Some(Self::DEFAULT_POOL_IDLE_TIMEOUT),
            pool_max_idle_per_host: None,
            max_concurrent_requests: Some(Self::DEFAULT_MAX_CONCURRENT_REQUESTS),
            acquire_timeout: Some(Self::DEFAULT_ACQUIRE_TIMEOUT),
            retry: true,
            request_timeout: Some(Self::DEFAULT_REQUEST_TIMEOUT),
        }
    }
}

#[derive(Clone, Debug)]
pub struct HttpSender {
    inner: hyper::Client<ConnectorService, hyper::Body>,
    version: HeaderValue,
    namespace: Option<HeaderValue>,
    #[cfg(any(feature = "remote", feature = "sync"))]
    remote_encryption: Option<crate::database::EncryptionContext>,
    shared: Arc<Shared>,
}

impl HttpSender {
    pub fn new(
        connector: ConnectorService,
        version: Option<&str>,
        namespace: Option<&str>,
        #[cfg(any(feature = "remote", feature = "sync"))] remote_encryption: Option<
            crate::database::EncryptionContext,
        >,
    ) -> Self {
        Self::with_options(
            connector,
            version,
            namespace,
            #[cfg(any(feature = "remote", feature = "sync"))]
            remote_encryption,
            &HttpClientOptions::default(),
        )
    }

    /// Builds the HTTP client with `options`. Clones of the sender share the
    /// client, and with it the pool of open connections to the server.
    pub(crate) fn with_options(
        connector: ConnectorService,
        version: Option<&str>,
        namespace: Option<&str>,
        #[cfg(any(feature = "remote", feature = "sync"))] remote_encryption: Option<
            crate::database::EncryptionContext,
        >,
        options: &HttpClientOptions,
    ) -> Self {
        let ver = version.unwrap_or(env!("CARGO_PKG_VERSION"));

        let version = HeaderValue::try_from(format!("libsql-remote-{ver}")).unwrap();
        let namespace = namespace.map(|v| HeaderValue::try_from(v).unwrap());

        let mut builder = hyper::Client::builder();
        if let Some(timeout) = options.pool_idle_timeout {
            builder.pool_idle_timeout(timeout);
        }
        // No more requests than the limit are in flight at once, so idle
        // connections beyond it would never all be used.
        let max_idle = options
            .pool_max_idle_per_host
            .or(options.max_concurrent_requests.filter(|max| *max > 0));
        if let Some(max_idle) = max_idle {
            builder.pool_max_idle_per_host(max_idle);
        }
        let shared = Shared::new(
            options.max_concurrent_requests,
            options.acquire_timeout,
            options.retry,
        );
        let shared = Arc::new(shared.with_request_timeout(options.request_timeout));
        let connector = {
            use tower::ServiceExt;

            // One call per TCP connection the client opens.
            let shared = shared.clone();
            ConnectorService::new(connector.map_request(move |uri| {
                shared.count_connect();
                uri
            }))
        };
        let inner = builder.build(connector);
        Self {
            inner,
            version,
            namespace,
            #[cfg(any(feature = "remote", feature = "sync"))]
            remote_encryption,
            shared,
        }
    }

    pub(crate) fn stats(&self) -> crate::hrana::shared::RemoteStats {
        self.shared.stats()
    }

    async fn send(
        self,
        url: Arc<str>,
        auth: Arc<str>,
        body: String,
    ) -> Result<super::HttpBody<ByteStream>> {
        let mut req_builder = hyper::Request::post(url.as_ref())
            .header(AUTHORIZATION, auth.as_ref())
            .header("x-libsql-client-version", self.version.clone());

        if let Some(namespace) = self.namespace {
            req_builder = req_builder.header("x-namespace", namespace);
        }

        #[cfg(any(feature = "remote", feature = "sync"))]
        if let Some(remote_encryption) = &self.remote_encryption {
            req_builder =
                req_builder.header("x-turso-encryption-key", remote_encryption.key.as_string());
        }

        let req = req_builder
            .body(hyper::Body::from(body))
            .map_err(|err| HranaError::Http(format!("{:?}", err)))?;

        let resp = self.inner.request(req).await.map_err(HranaError::from)?;

        let status = resp.status();
        if status != StatusCode::OK {
            let body = hyper::body::to_bytes(resp.into_body())
                .await
                .map_err(HranaError::from)?;
            let body = String::from_utf8(body.into()).unwrap();
            return Err(HranaError::from_response(status.as_u16(), status, &body));
        }

        let body: super::HttpBody<ByteStream> = if resp.is_end_stream() {
            let body = hyper::body::to_bytes(resp.into_body())
                .await
                .map_err(HranaError::from)?;
            super::HttpBody::from(body)
        } else {
            let stream = resp
                .into_body()
                .into_stream()
                .map_err(|e| std::io::Error::new(ErrorKind::Other, e));
            super::HttpBody::Stream(Box::new(stream))
        };

        Ok(body)
    }
}

impl HttpSend for HttpSender {
    type Stream = super::HttpBody<ByteStream>;
    type Result = BoxFuture<'static, Result<Self::Stream>>;

    fn http_send(&self, url: Arc<str>, auth: Arc<str>, body: String) -> Self::Result {
        let fut = self.clone().send(url, auth, body);
        Box::pin(fut)
    }

    fn oneshot(self, url: Arc<str>, auth: Arc<str>, body: String) {
        self.oneshot_holding(url, auth, body, None)
    }

    fn oneshot_holding(
        self,
        url: Arc<str>,
        auth: Arc<str>,
        body: String,
        slot: Option<super::shared::Slot>,
    ) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            tracing::warn!("tried to send request to `{url}` while no runtime was available");
            return;
        };
        let bounded = self.shared.request_timeout().is_some();
        rt.spawn(async move {
            // Until the server has answered, or will not be waited for.
            let _slot = slot;
            let request = async {
                // The response is read to its end, so that the TCP
                // connection is used again.
                if let Ok(mut body) = self.send(url, auth, body).await {
                    while body.next().await.is_some() {}
                }
            };
            if bounded {
                let _ = tokio::time::timeout(CLOSE_TIMEOUT, request).await;
            } else {
                request.await;
            }
        });
    }

    fn shared(&self) -> Option<Arc<Shared>> {
        Some(self.shared.clone())
    }
}

impl From<hyper::Error> for HranaError {
    fn from(value: hyper::Error) -> Self {
        HranaError::Http(value.to_string())
    }
}

impl HttpConnection<HttpSender> {
    pub(crate) fn new_with_connector(
        url: impl Into<String>,
        token: impl Into<String>,
        connector: ConnectorService,
        version: Option<&str>,
        namespace: Option<&str>,
        #[cfg(any(feature = "remote", feature = "sync"))] remote_encryption: Option<
            crate::database::EncryptionContext,
        >,
    ) -> Self {
        let inner = HttpSender::new(
            connector,
            version,
            namespace,
            #[cfg(any(feature = "remote", feature = "sync"))]
            remote_encryption,
        );
        Self::new(url.into(), token.into(), inner)
    }
}

#[async_trait::async_trait]
impl Conn for HttpConnection<HttpSender> {
    async fn execute(&self, sql: &str, params: Params) -> crate::Result<u64> {
        self.current_stream().execute(sql, params).await
    }

    async fn execute_batch(&self, sql: &str) -> crate::Result<BatchRows> {
        self.current_stream().execute_batch(sql).await
    }

    async fn execute_transactional_batch(&self, sql: &str) -> crate::Result<BatchRows> {
        self.current_stream().execute_transactional_batch(sql).await
    }

    async fn prepare(&self, sql: &str) -> crate::Result<Statement> {
        let stream = self.current_stream().clone();
        let stmt = crate::hrana::Statement::new(stream, sql.to_string(), true).await?;
        Ok(Statement {
            inner: Box::new(stmt),
        })
    }

    async fn query(&self, sql: &str, params: Params) -> crate::Result<Rows> {
        self.current_stream().query(sql, params).await
    }

    async fn query_stream(&self, sql: &str, params: Params) -> crate::Result<Rows> {
        self.current_stream().query_stream(sql, params).await
    }

    async fn transaction(
        &self,
        tx_behavior: crate::TransactionBehavior,
    ) -> crate::Result<crate::transaction::Transaction> {
        let stream = self.open_stream();
        let mut tx = HttpTransaction::open(stream, tx_behavior)
            .await
            .map_err(|e| crate::Error::Hrana(Box::new(e)))?;
        Ok(crate::Transaction {
            inner: Box::new(tx.clone()),
            conn: crate::Connection {
                conn: Arc::new(tx.stream().clone()),
            },
            close: Some(Box::new(|| {
                // make sure that Hrana connection is closed and all uncommitted changes
                // are rolled back when we're about to drop the transaction
                if let Ok(rt) = tokio::runtime::Handle::try_current() {
                    // transaction will rollback automatically after timeout on the server side
                    // this is gracefull rollback on best-effort basis
                    rt.spawn(async move {
                        let _ = tx.rollback().await;
                    });
                }
            })),
        })
    }

    fn interrupt(&self) -> crate::Result<()> {
        // Interrupt is a no-op for remote connections.
        Ok(())
    }

    fn busy_timeout(&self, _timeout: Duration) -> crate::Result<()> {
        // Busy timeout is a no-op for remote connections.
        Ok(())
    }

    fn is_autocommit(&self) -> bool {
        self.is_autocommit()
    }

    fn changes(&self) -> u64 {
        self.affected_row_count()
    }

    fn total_changes(&self) -> u64 {
        self.total_changes()
    }

    fn last_insert_rowid(&self) -> i64 {
        self.last_insert_rowid()
    }

    async fn reset(&self) {
        self.current_stream().reset().await;
    }
}

#[async_trait::async_trait]
impl crate::statement::Stmt for crate::hrana::Statement<HttpSender> {
    fn finalize(&mut self) {}

    async fn execute(&self, params: &Params) -> crate::Result<usize> {
        self.execute(params).await
    }

    async fn query(&self, params: &Params) -> crate::Result<Rows> {
        self.query(params).await
    }

    async fn run(&self, params: &Params) -> crate::Result<()> {
        self.run(params).await
    }

    fn interrupt(&self) -> crate::Result<()> {
        Err(crate::Error::Misuse(
            "interrupt is not supported for remote connections".to_string(),
        ))
    }

    fn reset(&self) {}

    fn parameter_count(&self) -> usize {
        let stmt = &self.inner;
        stmt.args.len() + stmt.named_args.len()
    }

    fn parameter_name(&self, idx: i32) -> Option<&str> {
        //FIXME: actual rules of named args are pretty convoluted and may require full AST parsing. Here we basically
        //       assume, that if one needs a param name, they don't use named and un-named params mixed in.
        if !self.inner.args.is_empty() {
            return None;
        }
        let named_param = self.inner.named_args.get(idx as usize)?;
        Some(&named_param.name)
    }

    fn column_count(&self) -> usize {
        self.cols.len()
    }

    fn columns(&self) -> Vec<crate::Column> {
        //FIXME: there are several blockers here:
        // 1. We cannot know the column types before sending a query, so this method will never return results right
        //    away.
        // 2. Even if we do execute query, Hrana doesn't return all info that Column exposes.
        // 3. Even if we would like to return some of the column info ie. column [ValueType], this information is not
        //    present in Hrana [Col] but rather inferred from the row cell type.
        self.cols
            .iter()
            .map(|name| crate::Column {
                name,
                origin_name: None,
                table_name: None,
                database_name: None,
                decl_type: None,
            })
            .collect()
    }
}

#[async_trait::async_trait]
impl Tx for HttpTransaction<HttpSender> {
    async fn commit(&mut self) -> crate::Result<()> {
        self.commit()
            .await
            .map_err(|e| crate::Error::Hrana(Box::new(e)))?;
        Ok(())
    }

    async fn rollback(&mut self) -> crate::Result<()> {
        self.rollback()
            .await
            .map_err(|e| crate::Error::Hrana(Box::new(e)))?;
        Ok(())
    }
}

/// The first statement of some SQL, with its params bound: SQLite's
/// `execute` and `query` run only that one.
struct First {
    stmt: Stmt,
    /// It only reads.
    read_only: bool,
    /// Its request also closes the stream: see
    /// [`HranaStream::closes_stream`].
    close: bool,
}

impl<T: HttpSend> HranaStream<T> {
    fn first_statement(&self, sql: &str, params: Params, want_rows: bool) -> crate::Result<First> {
        let Some(parsed) = crate::parser::Statement::parse(sql).next() else {
            return Err(crate::Error::Misuse(
                "no SQL statement provided".to_string(),
            ));
        };
        let parsed = parsed?;
        if parsed.kind == StmtKind::TxnEnd {
            self.end_lost_transaction()?;
        }
        let mut stmt = Stmt::new(parsed.stmt, want_rows);
        bind_params(params, &mut stmt);
        Ok(First {
            stmt,
            read_only: parsed.kind == StmtKind::Read,
            close: self.closes_stream(parsed.kind),
        })
    }
}

#[async_trait::async_trait]
impl Conn for HranaStream<HttpSender> {
    async fn execute(&self, sql: &str, params: Params) -> crate::Result<u64> {
        let first = self.first_statement(sql, params, false)?;
        let result = self
            .execute_with(first.stmt, first.close, first.read_only)
            .await
            .map_err(|e| crate::Error::Hrana(e.into()))?;
        Ok(result.affected_row_count)
    }

    async fn execute_batch(&self, sql: &str) -> crate::Result<BatchRows> {
        let mut stmts = Vec::new();
        let parse = crate::parser::Statement::parse(sql);
        let mut c = TxScopeCounter::default();
        let mut read_only = true;
        for s in parse {
            let s = s?;
            c.count(s.kind);
            read_only &= s.kind == StmtKind::Read;
            stmts.push(Stmt::new(s.stmt, false));
        }
        if c.end_tx() {
            self.end_lost_transaction()?;
        }
        let in_tx_scope = !self.is_autocommit() || c.begin_tx();
        let close = !in_tx_scope || c.end_tx();
        let res = self
            .batch_with(Batch::from_iter(stmts), close, read_only)
            .await
            .map_err(|e| crate::Error::Hrana(e.into()))?;
        unwrap_err(&res)?;
        let rows = res
            .step_results
            .into_iter()
            .map(|r| r.map(StmtResultRows::new).map(Rows::new))
            .collect::<Vec<_>>();

        Ok(BatchRows::new(rows))
    }

    async fn execute_transactional_batch(&self, sql: &str) -> crate::Result<BatchRows> {
        let mut stmts = Vec::new();
        let parse = crate::parser::Statement::parse(sql);
        for s in parse {
            let s = s?;

            if matches!(
                s.kind,
                StmtKind::TxnBegin | StmtKind::TxnBeginReadOnly | StmtKind::TxnEnd
            ) {
                return Err(Error::TransactionalBatchError(
                    "Transactions forbidden inside transactional batch".to_string(),
                ));
            }

            stmts.push(Stmt::new(s.stmt, false));
        }
        let res = self
            .batch_inner(Batch::transactional(stmts), true)
            .await
            .map_err(|e| crate::Error::Hrana(e.into()))?;
        unwrap_err(&res)?;
        let rows = res
            .step_results
            .into_iter()
            // skip the first row since this is related to the already injected
            // BEGIN statement.
            .skip(1)
            .map(|r| r.map(StmtResultRows::new).map(Rows::new))
            .collect::<Vec<_>>();

        // Skip the last row as well since this corresponds to the injected commit statement
        // that the user never sees.
        Ok(BatchRows::new_skip_last(rows, 2))
    }

    async fn prepare(&self, sql: &str) -> crate::Result<Statement> {
        let stmt = crate::hrana::Statement::new(self.clone(), sql.to_string(), true).await?;
        Ok(Statement {
            inner: Box::new(stmt),
        })
    }

    /// One request, with no `describe` first (the columns come with the
    /// rows) and no cursor: the response is read whole, so it does not
    /// matter how many of the rows the caller reads. Outside a transaction
    /// the request is on a stream of its own, inside one on this stream.
    async fn query(&self, sql: &str, params: Params) -> crate::Result<Rows> {
        let first = self.first_statement(sql, params, true)?;
        let result = self
            .execute_with(first.stmt, first.close, first.read_only)
            .await
            .map_err(|e| crate::Error::Hrana(e.into()))?;
        Ok(Rows::new(BufferedRows::new(result)))
    }

    /// The rows are read from a cursor: outside a transaction on a stream of
    /// its own, inside one on this stream.
    ///
    /// Only for a statement that reads, when this stream is to stay as it
    /// is. A cursor's response does not say whether the stream is left in a
    /// transaction, and cannot close it: `BEGIN`, `COMMIT` and the statement
    /// that finds a stream to close go the way of `query`, and so do
    /// writes inside a transaction, whose rows are few.
    async fn query_stream(&self, sql: &str, params: Params) -> crate::Result<Rows> {
        let first = self.first_statement(sql, params, true)?;
        let rows = if first.close && self.runs_one_shot(true) {
            HranaRows::open_on_own_stream(self, first.stmt, first.read_only).await
        } else if !first.close && first.read_only {
            HranaRows::open_in_transaction(self, first.stmt).await
        } else {
            let result = self
                .execute_with(first.stmt, first.close, first.read_only)
                .await
                .map_err(|e| crate::Error::Hrana(e.into()))?;
            return Ok(Rows::new(BufferedRows::new(result)));
        };
        Ok(Rows::new(
            rows.map_err(|e| crate::Error::Hrana(e.into()))?,
        ))
    }

    async fn transaction(
        &self,
        _tx_behavior: crate::TransactionBehavior,
    ) -> crate::Result<crate::transaction::Transaction> {
        todo!("sounds like nested transactions innit?")
    }

    fn interrupt(&self) -> crate::Result<()> {
        // Interrupt is a no-op for remote connections.
        Ok(())
    }

    fn busy_timeout(&self, _timeout: Duration) -> crate::Result<()> {
        // Busy timeout is a no-op for remote connections.
        Ok(())
    }

    fn is_autocommit(&self) -> bool {
        false // for streams this method is callable only when we're within explicit transaction
    }

    fn changes(&self) -> u64 {
        self.affected_row_count()
    }

    fn total_changes(&self) -> u64 {
        self.total_changes()
    }

    fn last_insert_rowid(&self) -> i64 {
        self.last_insert_rowid()
    }

    async fn reset(&self) {
        self.reset().await;
    }
}

#[cfg(test)]
mod test {
    use crate::hrana::fake::{autocommit, batch, pipeline, FakeSender};
    use crate::hrana::proto::{Batch, Stmt};
    use crate::hrana::stream::HranaStream;
    use crate::params::Params;

    fn stream(sender: &FakeSender) -> HranaStream<FakeSender> {
        HranaStream::open(
            sender.clone(),
            "http://db/v3/pipeline".into(),
            "http://db/v3/cursor".into(),
            "".into(),
        )
    }

    /// Whether the request of `sql` also closes the stream.
    fn closes(stream: &HranaStream<FakeSender>, sql: &str) -> bool {
        stream
            .first_statement(sql, Params::None, true)
            .unwrap()
            .close
    }

    /// Whether `sql` may be sent again when its request got no response.
    fn read_only(stream: &HranaStream<FakeSender>, sql: &str) -> bool {
        stream
            .first_statement(sql, Params::None, true)
            .unwrap()
            .read_only
    }

    #[test]
    fn only_a_query_that_reads_may_be_sent_again() {
        let stream = stream(&FakeSender::default());

        assert!(read_only(&stream, "SELECT x FROM t"));
        assert!(read_only(
            &stream,
            "WITH a AS (SELECT 1) SELECT * FROM a"
        ));
        for sql in [
            "INSERT INTO t VALUES (1) RETURNING x",
            "UPDATE t SET x = 1 RETURNING x",
            "DELETE FROM t RETURNING x",
            "CREATE TABLE u (x)",
            "COMMIT",
        ] {
            assert!(!read_only(&stream, sql), "{sql}");
        }
    }

    #[tokio::test]
    async fn a_query_runs_outside_a_transaction_unless_it_begins_or_is_in_one() {
        let sender = FakeSender::default();
        sender.respond(pipeline(Some("b1"), [batch(), autocommit(false)]));
        let stream = stream(&sender);

        assert!(closes(&stream, "SELECT 1"));
        assert!(closes(&stream, "INSERT INTO t VALUES (1) RETURNING x"));
        // Nothing to end: the server says so, on a stream of its own.
        assert!(closes(&stream, "COMMIT"));
        assert!(!closes(&stream, "BEGIN"));
        assert!(!closes(&stream, "BEGIN IMMEDIATE"));
        assert!(stream.first_statement("", Params::None, true).is_err());

        // After `BEGIN` as a statement, everything belongs to its stream.
        stream
            .batch_inner(Batch::single(Stmt::new("BEGIN", false)), false)
            .await
            .unwrap();
        assert!(!closes(&stream, "SELECT 1"));
        assert!(!closes(&stream, "INSERT INTO t VALUES (1)"));
        assert!(closes(&stream, "COMMIT"));
        assert!(closes(&stream, "ROLLBACK"));
    }
}
