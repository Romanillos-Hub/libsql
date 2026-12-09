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
    /// Use HTTP/2 if the server negotiates it.
    pub(crate) http2: bool,
    /// Use HTTP/2 without asking. Goes before `http2`.
    pub(crate) http2_prior_knowledge: bool,
    /// `None`: no pings.
    pub(crate) http2_keep_alive_interval: Option<Duration>,
    pub(crate) http2_keep_alive_timeout: Duration,
    pub(crate) http2_keep_alive_while_idle: bool,
}

/// Whether the client speaks HTTP/2 to the server.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Http2 {
    /// As upstream: whatever each connection negotiated, which is HTTP/1.1
    /// with the connectors this crate builds for it.
    #[default]
    Upstream,
    /// If the first connection negotiated it (ALPN, on TLS): then all
    /// requests share one connection. HTTP/1.1 otherwise.
    Negotiate,
    /// Always, without asking: for servers known to speak it, also over
    /// plain TCP ("prior knowledge").
    PriorKnowledge,
}

impl HttpClientOptions {
    pub(crate) const DEFAULT_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(20);
    pub(crate) const DEFAULT_MAX_CONCURRENT_REQUESTS: usize = 16;
    pub(crate) const DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);
    pub(crate) const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
    pub(crate) const DEFAULT_HTTP2_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(30);
    pub(crate) const DEFAULT_HTTP2_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(10);

    pub(crate) fn http2_mode(&self) -> Http2 {
        if self.http2_prior_knowledge {
            Http2::PriorKnowledge
        } else if self.http2 {
            Http2::Negotiate
        } else {
            Http2::Upstream
        }
    }

    /// What a remote `Database` uses unless its builder says otherwise.
    pub(crate) fn remote() -> Self {
        HttpClientOptions {
            pool_idle_timeout: Some(Self::DEFAULT_POOL_IDLE_TIMEOUT),
            pool_max_idle_per_host: None,
            max_concurrent_requests: Some(Self::DEFAULT_MAX_CONCURRENT_REQUESTS),
            acquire_timeout: Some(Self::DEFAULT_ACQUIRE_TIMEOUT),
            retry: true,
            request_timeout: Some(Self::DEFAULT_REQUEST_TIMEOUT),
            http2: false,
            http2_prior_knowledge: false,
            http2_keep_alive_interval: Some(Self::DEFAULT_HTTP2_KEEP_ALIVE_INTERVAL),
            http2_keep_alive_timeout: Self::DEFAULT_HTTP2_KEEP_ALIVE_TIMEOUT,
            http2_keep_alive_while_idle: false,
        }
    }
}

type HyperClient = hyper::Client<ConnectorService, hyper::Body>;

/// The HTTP client of a database, and how it came to speak the protocol it
/// speaks.
///
/// hyper shares one HTTP/2 connection among requests, and opens no second
/// one while the first is being set up, only when it is told beforehand
/// that every connection is HTTP/2. Left to find out per connection (ALPN),
/// it opens one connection per request that arrives before the first
/// connection is up: a burst on a cold pool costs as many TLS handshakes as
/// with HTTP/1.1.
///
/// So with [`Http2::Negotiate`] the client is built at the first request:
/// one connection is opened, by this type, and what it negotiated decides.
/// HTTP/2: a client told that every connection is HTTP/2. Otherwise: a
/// client as before. Either way the connection that was opened is the
/// first one the client uses. Requests that arrive meanwhile wait for the
/// decision, which they would have had to wait a connection for anyway.
#[derive(Debug)]
struct Clients {
    builder: hyper::client::Builder,
    /// Counts the connections it opens.
    connector: ConnectorService,
    mode: Http2,
    current: Arc<std::sync::Mutex<Option<Chosen>>>,
    /// Held while the first connection is opened.
    choosing: tokio::sync::Mutex<()>,
    /// How many clients were chosen: tells them apart.
    chosen: std::sync::atomic::AtomicU64,
    /// Whether the server has answered a request yet.
    answered: std::sync::atomic::AtomicBool,
    shared: Arc<Shared>,
}

#[derive(Clone, Debug)]
struct Chosen {
    client: HyperClient,
    http2: bool,
    /// Which of the clients chosen over time this is.
    generation: u64,
}

/// A connection of a client that speaks only HTTP/2 negotiated HTTP/1.1.
/// Nothing was sent on it.
#[derive(Debug)]
struct NoLongerHttp2;

impl std::fmt::Display for NoLongerHttp2 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the server no longer negotiates HTTP/2")
    }
}

impl std::error::Error for NoLongerHttp2 {}

/// Scheme and authority: what a connection is opened to.
fn origin(uri: &http::Uri) -> (Option<String>, Option<String>) {
    (
        uri.scheme_str().map(str::to_owned),
        uri.authority().map(|authority| authority.as_str().to_owned()),
    )
}

impl Clients {
    fn new(
        builder: hyper::client::Builder,
        connector: ConnectorService,
        mode: Http2,
        shared: Arc<Shared>,
    ) -> Self {
        let current = match mode {
            Http2::Upstream => Some(Chosen {
                client: builder.build(connector.clone()),
                http2: false,
                generation: 0,
            }),
            Http2::PriorKnowledge => {
                shared.set_http2(true);
                let mut builder = builder.clone();
                builder.http2_only(true);
                Some(Chosen {
                    client: builder.build(connector.clone()),
                    http2: true,
                    generation: 0,
                })
            }
            Http2::Negotiate => None,
        };
        Clients {
            builder,
            connector,
            mode,
            current: Arc::new(std::sync::Mutex::new(current)),
            choosing: tokio::sync::Mutex::new(()),
            chosen: std::sync::atomic::AtomicU64::new(1),
            answered: std::sync::atomic::AtomicBool::new(false),
            shared,
        }
    }

    /// The server answered a request.
    fn answered(&self) {
        self.answered
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// The error of a request that got no response. Only here can an
    /// error mean that the server did not process the request: once the
    /// response has begun, it did.
    fn request_error(&self, error: hyper::Error) -> HranaError {
        if not_processed(&error) {
            return HranaError::NotProcessed(error.to_string());
        }
        let never_answered = !self.answered.load(std::sync::atomic::Ordering::Relaxed);
        if self.mode == Http2::PriorKnowledge && never_answered && !error.is_connect() {
            return HranaError::Http(format!(
                "the server does not seem to accept HTTP/2 without negotiating it \
                 (`http2_prior_knowledge`): {error}"
            ));
        }
        HranaError::Http(error.to_string())
    }

    fn current(&self) -> Option<Chosen> {
        self.current.lock().unwrap().clone()
    }

    /// The client to send a request to `uri` with.
    async fn client(&self, uri: &http::Uri) -> Result<HyperClient> {
        if let Some(chosen) = self.current() {
            return Ok(chosen.client);
        }
        let _choosing = self.choosing.lock().await;
        if let Some(chosen) = self.current() {
            return Ok(chosen.client);
        }
        debug_assert_eq!(self.mode, Http2::Negotiate);

        use tower::ServiceExt;
        let socket = self
            .connector
            .clone()
            .oneshot(uri.clone())
            .await
            .map_err(|e| HranaError::Http(format!("error trying to connect: {e}")))?;
        let http2 = socket.connected().is_negotiated_h2();
        tracing::debug!("the server negotiated HTTP/{}", if http2 { "2" } else { "1.1" });

        let mut builder = self.builder.clone();
        if http2 {
            builder.http2_only(true);
        }
        let generation = self
            .chosen
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let connector = FirstSocket {
            first: Arc::new(std::sync::Mutex::new(Some((origin(uri), socket)))),
            connector: self.connector.clone(),
            http2,
            generation,
            // Not an `Arc`: the client is in `current`, and would keep
            // itself, its pool and its connections alive for ever.
            current: Arc::downgrade(&self.current),
        };
        let chosen = Chosen {
            client: builder.build(connector.into_service()),
            http2,
            generation,
        };
        self.shared.set_http2(http2);
        *self.current.lock().unwrap() = Some(chosen.clone());
        Ok(chosen.client)
    }
}

/// The connector of a client whose first connection is already open.
#[derive(Clone)]
struct FirstSocket {
    /// The connection that is already open, and what it was opened to.
    #[allow(clippy::type_complexity)]
    first: Arc<
        std::sync::Mutex<
            Option<(
                (Option<String>, Option<String>),
                Box<dyn crate::util::Socket>,
            )>,
        >,
    >,
    connector: ConnectorService,
    /// The client speaks HTTP/2 on every connection.
    http2: bool,
    /// Of the client this is the connector of.
    generation: u64,
    current: std::sync::Weak<std::sync::Mutex<Option<Chosen>>>,
}

impl FirstSocket {
    fn into_service(self) -> ConnectorService {
        ConnectorService::new(tower::service_fn(move |uri: http::Uri| {
            let this = self.clone();
            async move { this.connect(uri).await }
        }))
    }

    async fn connect(
        self,
        uri: http::Uri,
    ) -> std::result::Result<Box<dyn crate::util::Socket>, Box<dyn std::error::Error + Send + Sync>>
    {
        use tower::ServiceExt;

        {
            // Only for where it was opened to: a stream can be sent to
            // another host (`base_url`).
            let mut first = self.first.lock().unwrap();
            if matches!(&*first, Some((opened_to, _)) if *opened_to == origin(&uri)) {
                return Ok(first.take().unwrap().1);
            }
        }
        let socket = self.connector.oneshot(uri).await?;
        if self.http2 && !socket.connected().is_negotiated_h2() {
            // The client would speak HTTP/2 to a server that just chose
            // HTTP/1.1. This connection is of no use; the next request
            // finds out again what the server speaks. Unless a newer
            // client has been chosen since: that one stays.
            if let Some(current) = self.current.upgrade() {
                let mut current = current.lock().unwrap();
                if matches!(&*current, Some(chosen) if chosen.generation == self.generation) {
                    current.take();
                }
            }
            return Err(Box::new(NoLongerHttp2));
        }
        Ok(socket)
    }
}

#[derive(Clone, Debug)]
pub struct HttpSender {
    clients: Arc<Clients>,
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
        if options.http2_mode() != Http2::Upstream {
            // hyper's flow-control windows are its defaults, 2 MiB a stream
            // and 5 MiB a connection: enough for a response to arrive
            // without waiting for window updates, in all but the largest.
            builder
                .http2_keep_alive_interval(options.http2_keep_alive_interval)
                .http2_keep_alive_timeout(options.http2_keep_alive_timeout)
                .http2_keep_alive_while_idle(options.http2_keep_alive_while_idle);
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
        let clients = Clients::new(builder, connector, options.http2_mode(), shared.clone());
        Self {
            clients: Arc::new(clients),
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

        let client = self.clients.client(req.uri()).await?;
        let resp = client
            .request(req)
            .await
            .map_err(|e| self.clients.request_error(e))?;
        self.clients.answered();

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

/// Not for the error of a request that got no response: see
/// `Clients::request_error`.
impl From<hyper::Error> for HranaError {
    fn from(value: hyper::Error) -> Self {
        HranaError::Http(value.to_string())
    }
}

/// Whether an HTTP/2 server said, in so many words, that it did not and will
/// not process the request, so that sending it again cannot run it twice
/// (RFC 9113, sections 6.8 and 8.7):
///
/// - `RST_STREAM` with `REFUSED_STREAM`: "the stream is being closed prior
///   to any processing having occurred";
/// - `GOAWAY` with a last stream id below the request's stream: "streams
///   with higher-numbered identifiers were not or will not be processed".
///
/// `h2` gives the error of a received `GOAWAY` (remote, [`h2::Error::is_go_away`])
/// only to the streams above the frame's last stream id
/// (`Streams::recv_go_away`), and to requests it has not sent yet. The
/// streams at or below it, which the server may have processed, go on; if
/// the connection then ends without their response they fail with an I/O
/// error, which is not this. A `GOAWAY` that `h2` itself sends, for a
/// protocol error it found, is not remote, and not this either.
///
/// Also not processed: a request that needed a new connection, when the
/// connection did not negotiate the HTTP/2 the client speaks. Nothing was
/// sent on it.
///
/// Only for the error of a request without a response. After the response
/// headers, a reset says nothing about what the server did before.
fn not_processed(error: &hyper::Error) -> bool {
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        if cause.is::<NoLongerHttp2>() {
            return true;
        }
        if let Some(h2) = cause.downcast_ref::<h2::Error>() {
            let refused = h2.is_reset() && h2.reason() == Some(h2::Reason::REFUSED_STREAM);
            return h2.is_remote() && (h2.is_go_away() || refused);
        }
        source = cause.source();
    }
    false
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

/// HTTP/2: which protocol the client ends up speaking, how many connections
/// it opens, and which failed requests it sends again. Against servers in
/// memory, each at the other end of a [`tokio::io::duplex`].
#[cfg(test)]
mod test_http2 {
    use super::{Http2, HttpClientOptions, HttpSender};
    use crate::connection::Conn;
    use crate::hrana::fake::{batch, close, pipeline};
    use crate::hrana::stream::HranaStream;
    use crate::params::Params;
    use crate::util::ConnectorService;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use std::time::Duration;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};

    /// The client's end of a connection, saying what "TLS" negotiated.
    struct Socket {
        io: DuplexStream,
        negotiated_h2: bool,
    }

    impl hyper::client::connect::Connection for Socket {
        fn connected(&self) -> hyper::client::connect::Connected {
            let connected = hyper::client::connect::Connected::new();
            if self.negotiated_h2 {
                connected.negotiated_h2()
            } else {
                connected
            }
        }
    }

    impl AsyncRead for Socket {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.io).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for Socket {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.io).poll_write(cx, buf)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.io).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.io).poll_shutdown(cx)
        }
    }

    /// What the servers have seen.
    #[derive(Clone, Default)]
    struct Seen {
        connects: Arc<AtomicUsize>,
        requests: Arc<AtomicUsize>,
        /// Requests being answered right now, and the most there were.
        answering: Arc<AtomicUsize>,
        most_answering: Arc<AtomicUsize>,
        /// Connections that the client closed.
        closed: Arc<AtomicUsize>,
    }

    impl Seen {
        fn connects(&self) -> usize {
            self.connects.load(Ordering::SeqCst)
        }

        fn requests(&self) -> usize {
            self.requests.load(Ordering::SeqCst)
        }
    }

    /// A database whose connections are served in memory. `serve` gets the
    /// number of the connection, from 0, and the server's end of it, and
    /// says whether HTTP/2 was "negotiated" for it.
    fn database(
        options: HttpClientOptions,
        serve: impl Fn(usize, DuplexStream, Seen) -> bool + Send + Sync + 'static,
    ) -> (HttpSender, Seen) {
        let seen = Seen::default();
        let serve = Arc::new(serve);
        let connector = {
            let seen = seen.clone();
            tower::service_fn(move |_uri: http::Uri| {
                let nth = seen.connects.fetch_add(1, Ordering::SeqCst);
                let (client, server) = tokio::io::duplex(1 << 16);
                let negotiated_h2 = serve(nth, server, seen.clone());
                async move {
                    let socket: Box<dyn crate::util::Socket> = Box::new(Socket {
                        io: client,
                        negotiated_h2,
                    });
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(socket)
                }
            })
        };
        let sender = HttpSender::with_options(
            ConnectorService::new(connector),
            None,
            None,
            None,
            &options,
        );
        (sender, seen)
    }

    fn stream(sender: &HttpSender) -> HranaStream<HttpSender> {
        HranaStream::open(
            sender.clone(),
            "http://db/v3/pipeline".into(),
            "http://db/v3/cursor".into(),
            "".into(),
        )
    }

    fn answer() -> String {
        pipeline(None, [batch(), close()]).to_string()
    }

    /// A server that answers every request, over HTTP/1.1 or HTTP/2 as the
    /// client speaks, after `takes`.
    fn answers(io: DuplexStream, seen: Seen, takes: Duration, max_streams: Option<u32>) {
        let closed = seen.closed.clone();
        let service = hyper::service::service_fn(move |request: hyper::Request<hyper::Body>| {
            let seen = seen.clone();
            async move {
                seen.requests.fetch_add(1, Ordering::SeqCst);
                let answering = seen.answering.fetch_add(1, Ordering::SeqCst) + 1;
                seen.most_answering.fetch_max(answering, Ordering::SeqCst);
                let _ = hyper::body::to_bytes(request.into_body()).await;
                tokio::time::sleep(takes).await;
                seen.answering.fetch_sub(1, Ordering::SeqCst);
                Ok::<_, std::convert::Infallible>(hyper::Response::new(hyper::Body::from(answer())))
            }
        });
        tokio::spawn(async move {
            let mut http = hyper::server::conn::Http::new();
            if let Some(max_streams) = max_streams {
                http.http2_max_concurrent_streams(max_streams);
            }
            let _ = http.serve_connection(io, service).await;
            closed.fetch_add(1, Ordering::SeqCst);
        });
    }

    /// The other end of a link to `io` on which every byte takes `each_way`
    /// to arrive, in either direction.
    fn far_away(io: DuplexStream, each_way: Duration) -> DuplexStream {
        fn pump(
            mut from: tokio::io::ReadHalf<DuplexStream>,
            mut to: tokio::io::WriteHalf<DuplexStream>,
            each_way: Duration,
        ) {
            let (sent, mut arriving) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(async move {
                let mut buffer = vec![0; 1 << 16];
                while let Ok(read) = from.read(&mut buffer).await {
                    if read == 0 {
                        break;
                    }
                    let arrives = tokio::time::Instant::now() + each_way;
                    if sent.send((arrives, buffer[..read].to_vec())).is_err() {
                        break;
                    }
                }
            });
            tokio::spawn(async move {
                while let Some((arrives, bytes)) = arriving.recv().await {
                    tokio::time::sleep_until(arrives).await;
                    if to.write_all(&bytes).await.is_err() {
                        return;
                    }
                }
                let _ = to.shutdown().await;
            });
        }

        let (near, far) = tokio::io::duplex(1 << 16);
        let (io_read, io_write) = tokio::io::split(io);
        let (near_read, near_write) = tokio::io::split(near);
        pump(io_read, near_write, each_way);
        pump(near_read, io_write, each_way);
        far
    }

    /// An HTTP/2 server that refuses its first request (`RST_STREAM` with
    /// `REFUSED_STREAM`) and answers the rest.
    fn refuses_its_first_request(io: DuplexStream, seen: Seen) {
        tokio::spawn(async move {
            let mut connection = h2::server::handshake(io).await.unwrap();
            let mut first = true;
            while let Some(Ok((request, mut respond))) = connection.accept().await {
                seen.requests.fetch_add(1, Ordering::SeqCst);
                if std::mem::take(&mut first) {
                    respond.send_reset(h2::Reason::REFUSED_STREAM);
                    continue;
                }
                tokio::spawn(async move {
                    let mut body = request.into_body();
                    while let Some(Ok(chunk)) = body.data().await {
                        let _ = body.flow_control().release_capacity(chunk.len());
                    }
                    let mut send = respond
                        .send_response(http::Response::new(()), false)
                        .unwrap();
                    send.send_data(answer().into(), true).unwrap();
                });
            }
        });
    }

    /// An HTTP/2 server, by hand, that reads one request to its end and
    /// answers with `GOAWAY`, naming `last_stream_id` as the last stream it
    /// has processed or will. The request is on stream 1. Then it closes
    /// the connection, at once or when the client does.
    fn goes_away_after_a_request(mut io: DuplexStream, seen: Seen, last_stream_id: u32) {
        const DATA: u8 = 0;
        const HEADERS: u8 = 1;
        const SETTINGS: u8 = 4;
        const END_STREAM: u8 = 1;
        const ACK: u8 = 1;

        tokio::spawn(async move {
            let mut preface = [0; 24];
            io.read_exact(&mut preface).await.unwrap();
            assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
            // Its own, empty, SETTINGS.
            io.write_all(&[0, 0, 0, SETTINGS, 0, 0, 0, 0, 0])
                .await
                .unwrap();
            let mut gone = false;
            loop {
                let mut header = [0; 9];
                if io.read_exact(&mut header).await.is_err() {
                    return;
                }
                let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
                let (kind, flags) = (header[3], header[4]);
                let mut payload = vec![0; length as usize];
                io.read_exact(&mut payload).await.unwrap();

                if kind == SETTINGS && flags & ACK == 0 {
                    io.write_all(&[0, 0, 0, SETTINGS, ACK, 0, 0, 0, 0])
                        .await
                        .unwrap();
                }
                let ends_request = matches!(kind, DATA | HEADERS) && flags & END_STREAM != 0;
                if ends_request && !gone {
                    gone = true;
                    seen.requests.fetch_add(1, Ordering::SeqCst);
                    // GOAWAY: 8 bytes, on stream 0: last stream id, NO_ERROR.
                    let mut frame = vec![0, 0, 8, 7, 0, 0, 0, 0, 0];
                    frame.extend_from_slice(&last_stream_id.to_be_bytes());
                    frame.extend_from_slice(&[0, 0, 0, 0]);
                    io.write_all(&frame).await.unwrap();
                    if last_stream_id >= 1 {
                        // It took the request, and dies before answering.
                        return;
                    }
                }
            }
        });
    }

    /// As `Builder::http2(true)` leaves them.
    fn negotiate() -> HttpClientOptions {
        let mut options = HttpClientOptions::remote();
        options.http2 = true;
        assert_eq!(options.http2_mode(), Http2::Negotiate);
        options
    }

    async fn insert(sender: &HttpSender) -> crate::Result<u64> {
        Conn::execute(&stream(sender), "INSERT INTO t VALUES (1)", Params::None).await
    }

    /// Runs `statements` inserts at the same time.
    async fn burst(sender: &HttpSender, statements: usize) {
        let all = (0..statements).map(|_| insert(sender));
        for result in futures::future::join_all(all).await {
            result.unwrap();
        }
    }

    #[test]
    fn a_remote_database_negotiates_http2_unless_told_otherwise() {
        let upstream = HttpClientOptions::default();
        assert_eq!(upstream.http2_mode(), Http2::Upstream);

        // HTTP/2 is asked for: see `Builder::http2` for why.
        let mut options = HttpClientOptions::remote();
        assert_eq!(options.http2_mode(), Http2::Upstream);
        options.http2 = true;
        assert_eq!(options.http2_mode(), Http2::Negotiate);
        assert_eq!(
            options.http2_keep_alive_interval,
            Some(Duration::from_secs(30))
        );
        assert_eq!(options.http2_keep_alive_timeout, Duration::from_secs(10));
        assert!(!options.http2_keep_alive_while_idle);

        options.http2 = false;
        assert_eq!(options.http2_mode(), Http2::Upstream);
        options.http2_prior_knowledge = true;
        assert_eq!(options.http2_mode(), Http2::PriorKnowledge);
    }

    #[tokio::test]
    async fn a_burst_shares_one_connection_when_the_server_negotiates_http2() {
        let (sender, seen) = database(negotiate(), |_, io, seen| {
            answers(io, seen, Duration::from_millis(5), None);
            true
        });
        assert_eq!(sender.stats().http2, None, "not known yet");

        // On a cold pool: every request finds no connection.
        burst(&sender, 16).await;

        assert_eq!(seen.connects(), 1);
        assert_eq!(seen.requests(), 16);
        assert!(seen.most_answering.load(Ordering::SeqCst) > 1);
        let stats = sender.stats();
        assert_eq!((stats.http2, stats.connects), (Some(true), 1));
    }

    #[tokio::test]
    async fn the_client_speaks_http1_when_the_server_does_not_negotiate_http2() {
        let (sender, seen) = database(negotiate(), |_, io, seen| {
            answers(io, seen, Duration::from_millis(5), None);
            false
        });

        insert(&sender).await.unwrap();
        // One connection so far, and it is the one that was opened to find
        // out what the server speaks.
        assert_eq!(seen.connects(), 1);
        burst(&sender, 8).await;

        assert_eq!(sender.stats().http2, Some(false));
        assert_eq!(seen.requests(), 9);
        // A connection per request in flight, as HTTP/1.1 needs.
        assert!((2..=8).contains(&seen.connects()), "{}", seen.connects());
        assert_eq!(seen.most_answering.load(Ordering::SeqCst), seen.connects());
    }

    #[tokio::test]
    async fn prior_knowledge_speaks_http2_without_negotiating() {
        let mut options = HttpClientOptions::remote();
        options.http2_prior_knowledge = true;
        let (sender, seen) = database(options, |_, io, seen| {
            answers(io, seen, Duration::from_millis(5), None);
            // Nothing negotiated: plain TCP.
            false
        });
        assert_eq!(sender.stats().http2, Some(true));

        burst(&sender, 16).await;

        assert_eq!((seen.connects(), seen.requests()), (1, 16));
    }

    #[tokio::test]
    async fn upstream_options_leave_the_protocol_to_each_connection() {
        let (sender, seen) = database(HttpClientOptions::default(), |_, io, seen| {
            answers(io, seen, Duration::from_millis(5), None);
            false
        });

        burst(&sender, 4).await;

        assert_eq!(sender.stats().http2, None);
        assert_eq!((seen.connects(), seen.requests()), (4, 4));
    }

    /// `SETTINGS_MAX_CONCURRENT_STREAMS`: the requests over it wait on the
    /// one connection, they do not open another.
    #[tokio::test]
    async fn the_servers_limit_on_concurrent_streams_is_respected() {
        let (sender, seen) = database(negotiate(), |_, io, seen| {
            answers(io, seen, Duration::from_millis(20), Some(2));
            true
        });
        // The first request finds out about the limit.
        insert(&sender).await.unwrap();

        burst(&sender, 12).await;

        assert_eq!((seen.connects(), seen.requests()), (1, 13));
        assert_eq!(seen.most_answering.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_request_the_server_refused_is_sent_again_even_if_it_writes() {
        let (sender, seen) = database(negotiate(), |_, io, seen| {
            refuses_its_first_request(io, seen);
            true
        });

        assert_eq!(insert(&sender).await.unwrap(), 0);

        assert_eq!((seen.connects(), seen.requests()), (1, 2));
        assert_eq!(sender.stats().retries, 1);
    }

    #[tokio::test]
    async fn a_refused_request_is_an_error_of_its_own_when_retry_is_off() {
        let mut options = negotiate();
        options.retry = false;
        let (sender, seen) = database(options, |_, io, seen| {
            refuses_its_first_request(io, seen);
            true
        });

        let err = insert(&sender).await.unwrap_err();

        assert!(err.is_not_processed(), "{err}");
        assert_eq!(seen.requests(), 1);
        assert_eq!(sender.stats().retries, 0);
    }

    /// A request with a baton is otherwise never sent again: the server may
    /// have run it, and changed the baton. Refused, it did neither.
    #[tokio::test]
    async fn a_refused_request_of_a_transaction_is_sent_again_with_its_baton() {
        use crate::hrana::fake::autocommit;

        // The connection answers `BEGIN`, refuses the next request, and
        // answers it the second time.
        let (sender, seen) = database(negotiate(), |_, io, seen| {
            tokio::spawn(async move {
                let mut connection = h2::server::handshake(io).await.unwrap();
                let mut nth = 0;
                while let Some(Ok((request, mut respond))) = connection.accept().await {
                    nth += 1;
                    seen.requests.fetch_add(1, Ordering::SeqCst);
                    if nth == 2 {
                        respond.send_reset(h2::Reason::REFUSED_STREAM);
                        continue;
                    }
                    let seen = seen.clone();
                    tokio::spawn(async move {
                        let mut body = request.into_body();
                        let mut received = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                            received.extend_from_slice(&chunk);
                        }
                        let received: serde_json::Value =
                            serde_json::from_slice(&received).unwrap();
                        if nth == 3 && received["baton"] == "b1" {
                            seen.answering.fetch_add(1, Ordering::SeqCst);
                        }
                        let answer = pipeline(Some("b1"), [batch(), autocommit(false)]);
                        let mut send = respond
                            .send_response(http::Response::new(()), false)
                            .unwrap();
                        send.send_data(answer.to_string().into(), true).unwrap();
                    });
                }
            });
            true
        });
        let stream = stream(&sender);
        Conn::execute(&stream, "BEGIN", Params::None).await.unwrap();

        Conn::execute(&stream, "INSERT INTO t VALUES (1)", Params::None)
            .await
            .unwrap();

        assert_eq!((seen.connects(), seen.requests()), (1, 3));
        assert_eq!(sender.stats().retries, 1);
        assert_eq!(
            seen.answering.load(Ordering::SeqCst),
            1,
            "the retry carried the baton"
        );
    }

    /// `GOAWAY` with a last stream id below the request's: the server says
    /// it has not processed the request and will not.
    #[tokio::test]
    async fn a_request_beyond_a_goaway_is_sent_again_on_a_new_connection() {
        let (sender, seen) = database(negotiate(), |nth, io, seen| {
            if nth == 0 {
                goes_away_after_a_request(io, seen, 0);
            } else {
                answers(io, seen, Duration::ZERO, None);
            }
            true
        });

        assert_eq!(insert(&sender).await.unwrap(), 0);

        assert_eq!((seen.connects(), seen.requests()), (2, 2));
        assert_eq!(sender.stats().retries, 1);
    }

    /// `GOAWAY` naming the request's stream as one the server took, and no
    /// response: the statement may have run.
    #[tokio::test]
    async fn a_request_a_goaway_may_have_processed_is_not_sent_again_if_it_writes() {
        let (sender, seen) = database(negotiate(), |_, io, seen| {
            goes_away_after_a_request(io, seen, 1);
            true
        });

        let err = insert(&sender).await.unwrap_err();

        assert!(!err.is_not_processed(), "{err}");
        assert_eq!((seen.connects(), seen.requests()), (1, 1));
        assert_eq!(sender.stats().retries, 0);

        // A statement that only reads is, as after any lost connection.
        let select = Conn::execute(&stream(&sender), "SELECT 1", Params::None).await;
        assert!(select.is_err());
        assert_eq!(sender.stats().retries, 1);
        assert_eq!(seen.requests(), 3);
    }

    /// The client was built to speak HTTP/2 on every connection. A server
    /// that stops negotiating it must not be spoken HTTP/2 to.
    #[tokio::test]
    async fn the_protocol_is_decided_again_when_the_server_changes_its_mind() {
        let mut options = negotiate();
        options.pool_idle_timeout = Some(Duration::from_millis(20));
        let (sender, seen) = database(options, |nth, io, seen| {
            answers(io, seen, Duration::ZERO, None);
            nth == 0
        });
        insert(&sender).await.unwrap();
        assert_eq!(sender.stats().http2, Some(true));
        // The connection is closed for being idle.
        tokio::time::sleep(Duration::from_millis(100)).await;

        // The request that opens the second connection is not sent on it,
        // not a byte of HTTP/2: it is sent again, over HTTP/1.1, on a third.
        insert(&sender).await.unwrap();

        let stats = sender.stats();
        assert_eq!((stats.http2, stats.retries), (Some(false), 1));
        assert_eq!((seen.connects(), seen.requests()), (3, 2));
    }

    #[tokio::test]
    async fn without_retry_the_change_of_mind_fails_one_request() {
        let mut options = negotiate();
        options.pool_idle_timeout = Some(Duration::from_millis(20));
        options.retry = false;
        let (sender, seen) = database(options, |nth, io, seen| {
            answers(io, seen, Duration::ZERO, None);
            nth == 0
        });
        insert(&sender).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let err = insert(&sender).await.unwrap_err();
        assert!(err.is_not_processed(), "{err}");
        assert!(err.to_string().contains("no longer negotiates HTTP/2"), "{err}");
        assert_eq!(seen.requests(), 1);

        insert(&sender).await.unwrap();
        assert_eq!(sender.stats().http2, Some(false));
    }

    /// One round trip a request, whatever the protocol: nothing waits for
    /// an answer of the server before the request is all sent.
    #[tokio::test(start_paused = true)]
    async fn a_request_on_a_warm_connection_takes_one_round_trip() {
        const EACH_WAY: Duration = Duration::from_millis(10);

        let mut prior_knowledge = HttpClientOptions::remote();
        prior_knowledge.http2_prior_knowledge = true;
        for (options, http2) in [
            (negotiate(), true),
            (negotiate(), false),
            (prior_knowledge, false),
            (HttpClientOptions::remote(), false),
        ] {
            let mode = options.http2_mode();
            let (sender, seen) = database(options, move |_, io, seen| {
                answers(far_away(io, EACH_WAY), seen, Duration::ZERO, None);
                http2
            });
            // Opens the connection.
            insert(&sender).await.unwrap();

            for _ in 0..5 {
                let sent = tokio::time::Instant::now();
                insert(&sender).await.unwrap();
                assert_eq!(sent.elapsed(), 2 * EACH_WAY, "{mode:?}, HTTP/2: {http2}");
            }
            assert_eq!(seen.connects(), 1);
        }
    }

    /// The client that was chosen must not keep itself alive.
    #[tokio::test]
    async fn dropping_the_database_closes_its_connections() {
        let mut prior_knowledge = HttpClientOptions::remote();
        prior_knowledge.http2_prior_knowledge = true;
        for (mut options, http2) in [
            (negotiate(), true),
            (negotiate(), false),
            (prior_knowledge, false),
            (HttpClientOptions::remote(), false),
        ] {
            // Nothing else closes them.
            options.pool_idle_timeout = None;
            let mode = options.http2_mode();
            let (sender, seen) = database(options, move |_, io, seen| {
                answers(io, seen, Duration::ZERO, None);
                http2
            });
            insert(&sender).await.unwrap();
            assert_eq!(seen.closed.load(Ordering::SeqCst), 0);

            drop(sender);

            for _ in 0..100 {
                if seen.closed.load(Ordering::SeqCst) == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                seen.closed.load(Ordering::SeqCst),
                1,
                "{mode:?}, HTTP/2: {http2}"
            );
        }
    }

    /// A reset after the response has begun says nothing about what the
    /// server did before it: the status may be the statement's own.
    #[tokio::test]
    async fn a_response_cut_short_by_a_refusal_is_not_sent_again_if_it_writes() {
        let (sender, seen) = database(negotiate(), |_, io, seen| {
            tokio::spawn(async move {
                let mut connection = h2::server::handshake(io).await.unwrap();
                while let Some(Ok((_request, mut respond))) = connection.accept().await {
                    seen.requests.fetch_add(1, Ordering::SeqCst);
                    let status = if seen.requests() == 1 { 500 } else { 200 };
                    let response = http::Response::builder().status(status).body(());
                    let mut send = respond.send_response(response.unwrap(), false).unwrap();
                    tokio::spawn(async move {
                        // Once the client has the headers.
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        send.send_reset(h2::Reason::REFUSED_STREAM);
                    });
                }
            });
            true
        });

        // Once with a status that is an error, once with 200.
        for _ in 0..2 {
            let err = insert(&sender).await.unwrap_err();
            assert!(!err.is_not_processed(), "{err}");
        }

        assert_eq!(seen.requests(), 2);
        assert_eq!(sender.stats().retries, 0);
    }

    #[tokio::test]
    async fn prior_knowledge_says_so_when_the_server_only_speaks_http1() {
        let mut options = HttpClientOptions::remote();
        options.http2_prior_knowledge = true;
        let (sender, _seen) = database(options, |_, io, _| {
            tokio::spawn(async move {
                let service = hyper::service::service_fn(|_request| async {
                    Ok::<_, std::convert::Infallible>(hyper::Response::new(hyper::Body::empty()))
                });
                let mut http = hyper::server::conn::Http::new();
                let _ = http.http1_only(true).serve_connection(io, service).await;
            });
            false
        });

        let err = insert(&sender).await.unwrap_err();

        assert!(err.to_string().contains("http2_prior_knowledge"), "{err}");
    }

    /// A stream can be sent to another host (`base_url`). The connection
    /// that was opened to find out what the server speaks is not for it.
    #[tokio::test]
    async fn the_first_connection_is_only_for_where_it_was_opened_to() {
        let (sender, seen) = database(negotiate(), |_, io, seen| {
            answers(io, seen, Duration::ZERO, None);
            true
        });
        let elsewhere = HranaStream::open(
            sender.clone(),
            "http://elsewhere/v3/pipeline".into(),
            "http://elsewhere/v3/cursor".into(),
            "".into(),
        );
        // Both find out at once: one opens the connection, to its host.
        let (here, there) = tokio::join!(
            insert(&sender),
            Conn::execute(&elsewhere, "INSERT INTO t VALUES (1)", Params::None)
        );
        here.unwrap();
        there.unwrap();

        assert_eq!((seen.connects(), seen.requests()), (2, 2));
    }
}
