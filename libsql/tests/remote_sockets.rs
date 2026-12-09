//! The remote client against a real libsql-server, over real TCP sockets:
//! what the simulated network of `libsql-server/tests/hrana/pool.rs` cannot
//! show. Connections are counted by a TCP proxy between client and server.
//!
//! The test is ignored unless asked for, because it needs a server:
//!
//! ```sh
//! docker run --rm -p 127.0.0.1:58231:8080 -p 127.0.0.1:58232:9090 \
//!     -e SQLD_ADMIN_LISTEN_ADDR=0.0.0.0:9090 \
//!     ghcr.io/tursodatabase/libsql-server:v0.24.33
//!
//! LIBSQL_TEST_URL=http://127.0.0.1:58231 \
//! LIBSQL_TEST_METRICS_URL=http://127.0.0.1:58232/metrics \
//!     cargo test -p libsql-remote-pooled --test remote_sockets -- --ignored --nocapture
//! ```
//!
//! `LIBSQL_TEST_URL` must be `http://`: the proxy passes bytes through, so
//! the client would refuse a TLS certificate for another host.
//! `LIBSQL_TEST_AUTH_TOKEN` is optional. With `LIBSQL_TEST_METRICS_URL` (the
//! server's admin API) the test also checks how many streams are open on the
//! server; it then needs the server to itself.
#![cfg(all(feature = "remote", feature = "tls"))]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use libsql::{Builder, Connection, Database, TransactionBehavior};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// libsql-server expires a stream that no request used for 10 seconds.
const LONGER_THAN_STREAM_EXPIRY: Duration = Duration::from_secs(11);

/// A TCP proxy to the server that counts the connections it accepts.
#[derive(Clone)]
struct Proxy {
    url: String,
    connects: Arc<AtomicUsize>,
}

impl Proxy {
    async fn start(upstream: &str) -> Proxy {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let connects = Arc::new(AtomicUsize::new(0));
        let upstream = upstream.to_string();
        let counter = connects.clone();
        tokio::spawn(async move {
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                counter.fetch_add(1, Ordering::SeqCst);
                let upstream = upstream.clone();
                tokio::spawn(async move {
                    if let Ok(mut server) = TcpStream::connect(&upstream).await {
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                    }
                });
            }
        });
        Proxy { url, connects }
    }

    fn connects(&self) -> usize {
        self.connects.load(Ordering::SeqCst)
    }
}

struct Server {
    /// `host:port` of the server.
    address: String,
    token: String,
    metrics_url: Option<String>,
}

impl Server {
    fn from_env() -> Option<Server> {
        let Ok(url) = std::env::var("LIBSQL_TEST_URL") else {
            eprintln!("LIBSQL_TEST_URL is not set: nothing tested");
            return None;
        };
        let address = url
            .strip_prefix("http://")
            .expect("LIBSQL_TEST_URL must start with http://")
            .trim_end_matches('/')
            .to_string();
        Some(Server {
            address,
            token: std::env::var("LIBSQL_TEST_AUTH_TOKEN").unwrap_or_default(),
            metrics_url: std::env::var("LIBSQL_TEST_METRICS_URL").ok(),
        })
    }

    /// The value of the server's `libsql_server_stream_handles` gauge, if the
    /// test was told where the server's metrics are.
    async fn open_streams(&self) -> Option<usize> {
        let url = self.metrics_url.as_ref()?;
        let rest = url.strip_prefix("http://").expect("metrics over http://");
        let (address, path) = match rest.split_once('/') {
            Some((address, path)) => (address, format!("/{path}")),
            None => (rest, "/".to_string()),
        };
        let mut stream = TcpStream::connect(address).await.unwrap();
        let request = format!("GET {path} HTTP/1.0\r\nHost: {address}\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        let value = response
            .lines()
            .find_map(|line| line.strip_prefix("libsql_server_stream_handles "))
            // The gauge does not exist before the first stream.
            .map_or(0.0, |value| value.trim().parse::<f64>().unwrap());
        Some(value as usize)
    }

    /// Checks the streams open on the server, when that can be known.
    #[track_caller]
    fn assert_open_streams(&self, open: Option<usize>, expected: usize) {
        if let Some(open) = open {
            assert_eq!(open, expected, "streams open on the server");
        }
    }
}

/// Time for the requests the client sends in the background, to close a
/// stream it is done with, to get their answer.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(300)).await;
}

async fn count(conn: &Connection, table: &str) -> libsql::Result<i64> {
    // Stops at the first row: outside a transaction that leaves nothing
    // unread on the TCP connection.
    let mut rows = conn
        .query(&format!("select count(*) from {table}"), ())
        .await?;
    rows.next().await?.unwrap().get(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a libsql-server: see the top of this file"]
async fn remote_connections_reuse_sockets_and_leave_no_streams() {
    let Some(server) = Server::from_env() else {
        return;
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let table = format!("remote_sockets_{nanos}");
    let table = table.as_str();

    // --- One TCP connection for any number of connections, one at a time.
    let proxy = Proxy::start(&server.address).await;
    let db = Builder::new_remote(proxy.url.clone(), server.token.clone())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    conn.execute(&format!("create table {table} (x integer)"), ())
        .await
        .unwrap();

    for i in 0..20 {
        let conn = db.connect().unwrap();
        conn.execute(&format!("insert into {table} (x) values (?)"), [i])
            .await
            .unwrap();
        assert_eq!(count(&conn, table).await.unwrap(), i + 1);
        let stmt = conn
            .prepare(&format!("select x from {table} where x = ?"))
            .await
            .unwrap();
        let mut rows = stmt.query([i]).await.unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            i
        );
    }
    assert_eq!(proxy.connects(), 1, "TCP connections for 81 requests");
    let stats = db.stats().unwrap();
    assert_eq!((stats.connects, stats.requests), (1, 81));
    server.assert_open_streams(server.open_streams().await, 0);

    // --- A transaction beside plain statements.
    let tx = conn.transaction().await.unwrap();
    tx.execute(&format!("insert into {table} (x) values (100)"), ())
        .await
        .unwrap();
    assert_eq!(count(&conn, table).await.unwrap(), 20);
    assert_eq!(count(&tx, table).await.unwrap(), 21);
    server.assert_open_streams(server.open_streams().await, 1);
    assert_eq!(db.stats().unwrap().open_transactions, 1);
    tx.commit().await.unwrap();
    assert_eq!(count(&conn, table).await.unwrap(), 21);
    server.assert_open_streams(server.open_streams().await, 0);

    // --- Rows read from the server as they are asked for.
    let mut rows = conn
        .query_stream(&format!("select x from {table} order by x"), ())
        .await
        .unwrap();
    let mut read = 0;
    while let Some(row) = rows.next().await.unwrap() {
        row.get::<i64>(0).unwrap();
        read += 1;
    }
    assert_eq!(read, 21);
    settle().await;
    server.assert_open_streams(server.open_streams().await, 0);
    assert_eq!(proxy.connects(), 1, "rows read to the end");

    // --- Rows left unread cost the TCP connection only with `query_stream`.
    for _ in 0..5 {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .await
            .unwrap();
        // One row of many, and no row at all.
        let mut rows = tx
            .query(
                &format!("select x from {table} where x >= ?1 order by x"),
                [0],
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0
        );
        drop(rows);
        tx.query(&format!("select x from {table}"), ())
            .await
            .unwrap();
        let mut stmt = tx
            .prepare(&format!("select x from {table} where x >= ?1 order by x"))
            .await
            .unwrap();
        assert_eq!(stmt.query_row([1]).await.unwrap().get::<i64>(0).unwrap(), 1);
        assert!(tx.query("select nope", ()).await.is_err());
        tx.execute(&format!("update {table} set x = x where x = 1"), ())
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let mut rows = conn
            .query(&format!("select x from {table} order by x"), ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap();
        drop(rows);
    }
    assert_eq!(proxy.connects(), 1, "rows left unread");
    server.assert_open_streams(server.open_streams().await, 0);

    // Streamed rows read to the end, with the next request sent at once.
    // The HTTP client takes the connection back in a task of its own when
    // the response ends, and now and then the next request gets there
    // first and opens a second connection. Both are kept and used again.
    for _ in 0..5 {
        let tx = conn.transaction().await.unwrap();
        let mut rows = tx
            .query_stream(&format!("select x from {table}"), ())
            .await
            .unwrap();
        while rows.next().await.unwrap().is_some() {}
        tx.commit().await.unwrap();
        let mut rows = conn
            .query_stream(&format!("select x from {table}"), ())
            .await
            .unwrap();
        while rows.next().await.unwrap().is_some() {}
    }
    settle().await;
    assert!(proxy.connects() <= 2, "{}", proxy.connects());
    server.assert_open_streams(server.open_streams().await, 0);

    // Streamed rows that are dropped early: the rest of the response cannot
    // be skipped, so the HTTP client closes its connection.
    // Three times: there may be two connections to lose.
    let connects = proxy.connects();
    for _ in 0..3 {
        let mut rows = conn
            .query_stream(&format!("select x from {table} order by x"), ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap();
        drop(rows);
        settle().await;
        assert_eq!(count(&conn, table).await.unwrap(), 21);
    }
    assert!(proxy.connects() > connects, "streamed rows dropped early");
    server.assert_open_streams(server.open_streams().await, 0);

    // --- Idle for longer than the server keeps a stream.
    let tx = conn.transaction().await.unwrap();
    tx.execute(&format!("insert into {table} (x) values (200)"), ())
        .await
        .unwrap();
    let connects = proxy.connects();
    tokio::time::sleep(LONGER_THAN_STREAM_EXPIRY).await;

    // The connection has no stream to lose, and still has its socket.
    assert_eq!(count(&conn, table).await.unwrap(), 21);
    conn.execute(&format!("insert into {table} (x) values (201)"), ())
        .await
        .unwrap();
    assert_eq!(proxy.connects(), connects, "no new TCP connection");
    // The transaction is gone, and says so.
    let err = tx
        .execute(&format!("insert into {table} (x) values (202)"), ())
        .await
        .unwrap_err();
    assert!(err.is_stream_expired(), "{err}");
    let err = tx.commit().await.unwrap_err();
    assert!(err.is_transaction_lost(), "{err}");
    assert_eq!(count(&conn, table).await.unwrap(), 22);
    assert_eq!(db.stats().unwrap().in_flight, 0);
    server.assert_open_streams(server.open_streams().await, 0);

    // --- A burst is held to the limit on concurrent requests.
    const LIMIT: usize = 4;
    const TASKS: i64 = 64;
    let burst_proxy = Proxy::start(&server.address).await;
    let burst_db = Builder::new_remote(burst_proxy.url.clone(), server.token.clone())
        .max_concurrent_requests(LIMIT)
        .build()
        .await
        .unwrap();
    let burst_db = Arc::new(burst_db);
    let burst = |db: Arc<Database>| {
        let tasks = (0..TASKS).map(move |i| {
            let db = db.clone();
            async move {
                let conn = db.connect()?;
                let mut rows = conn.query("select ?1 + 1", [i]).await?;
                let stats = db.stats().unwrap();
                assert!(stats.in_flight <= LIMIT, "{stats:?}");
                rows.next().await?.unwrap().get::<i64>(0)
            }
        });
        join_all(tasks)
    };
    let values = burst(burst_db.clone()).await;
    assert_eq!(values, (1..=TASKS).collect::<Vec<_>>());
    let cold = burst_proxy.connects();
    let values = burst(burst_db.clone()).await;
    assert_eq!(values, (1..=TASKS).collect::<Vec<_>>());
    let warm = burst_proxy.connects() - cold;
    eprintln!(
        "{TASKS} statements at once, at most {LIMIT} in flight: \
         {cold} TCP connections with a cold pool, {warm} more with a warm one"
    );
    // The limit is on requests; while its pool is cold the HTTP client can
    // open a few more connections than that. Without the limit there would
    // be one per statement.
    assert!((LIMIT..=2 * LIMIT).contains(&cold), "{cold}");
    assert!(warm <= LIMIT, "{warm}");
    let stats = burst_db.stats().unwrap();
    assert_eq!(stats.requests, 2 * TASKS as u64);
    assert_eq!((stats.in_flight, stats.waiting, stats.retries), (0, 0, 0));
    server.assert_open_streams(server.open_streams().await, 0);

    conn.execute(&format!("drop table {table}"), ())
        .await
        .unwrap();
}

/// Runs the tasks at the same time, on the runtime's threads, and returns
/// their values in order.
async fn join_all<F>(tasks: impl Iterator<Item = F>) -> Vec<i64>
where
    F: std::future::Future<Output = libsql::Result<i64>> + Send + 'static,
{
    let handles: Vec<_> = tasks.map(tokio::spawn).collect();
    let mut values = Vec::new();
    for handle in handles {
        values.push(handle.await.unwrap().unwrap());
    }
    values
}
