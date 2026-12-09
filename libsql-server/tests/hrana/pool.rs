//! How the remote client uses TCP connections and Hrana streams: connections
//! of one `Database` share the HTTP client, and a statement outside a
//! transaction leaves no stream behind on the server.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use hyper::Uri;
use libsql::{Builder, Connection, Database, TransactionBehavior};
use libsql_server::config::{DbConfig, UserApiConfig};
use tempfile::tempdir;
use tower::Service;

use crate::common::net::{SimServer, TestServer, TurmoilConnector, TurmoilStream};
use crate::common::snapshot_metrics;

/// Counts the TCP connections the client opens.
#[derive(Clone, Default)]
struct CountingConnector {
    connects: Arc<AtomicUsize>,
}

impl CountingConnector {
    fn connects(&self) -> usize {
        self.connects.load(Ordering::SeqCst)
    }
}

impl Service<Uri> for CountingConnector {
    type Response = TurmoilStream;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = std::io::Result<Self::Response>> + Send + 'static>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        self.connects.fetch_add(1, Ordering::SeqCst);
        TurmoilConnector.call(uri)
    }
}

fn sim() -> turmoil::Sim<'static> {
    turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build()
}

/// A simulation where every message takes the same time, for the tests that
/// look at what happens at the same time.
fn even_sim() -> turmoil::Sim<'static> {
    turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .min_message_latency(Duration::from_millis(5))
        .max_message_latency(Duration::from_millis(5))
        .build()
}

const URL: &str = "http://primary:8080";

/// A remote database with the default settings.
async fn open(connector: &CountingConnector) -> libsql::Result<Database> {
    Builder::new_remote(URL.to_string(), String::new())
        .connector(connector.clone())
        .build()
        .await
}

/// A server that keeps its data in `path`, so the data is still there after
/// `Sim::bounce`.
async fn server_at(path: Arc<Path>) -> turmoil::Result {
    start(path, 128).await
}

/// A server that opens at most `max_connections` database connections, and
/// answers `429` to a request that waits a second for one. Every stream holds
/// a connection, so a client that leaves streams open soon gets that answer.
async fn server_with_connections(max_connections: usize) -> turmoil::Result {
    let tmp = tempdir()?;
    start(tmp.path().to_owned().into(), max_connections).await
}

async fn start(path: Arc<Path>, max_connections: usize) -> turmoil::Result {
    let server = TestServer {
        path,
        user_api_config: UserApiConfig {
            hrana_ws_acceptor: None,
            ..Default::default()
        },
        db_config: DbConfig {
            connection_creation_timeout: Some(Duration::from_secs(1)),
            disable_intelligent_throttling: true,
            ..Default::default()
        },
        max_concurrent_connections: max_connections,
        ..Default::default()
    };
    server.start_sim(8080).await?;
    Ok(())
}

/// Checks how many streams are open on the server, where that can be known.
///
/// The server's gauge is a static of the process, tied to the metrics
/// recorder of the thread that used it first. With `cargo nextest` each test
/// has its own process and the gauge is exact; with `cargo test` it mixes the
/// servers of every test running, so it is not checked. That is why the tests
/// that count streams also use `server_with_connections`: there a stream left
/// open makes a later statement fail, whatever runs the tests.
#[track_caller]
fn assert_open_streams(expected: usize) {
    if std::env::var_os("NEXTEST").is_some() {
        let open = snapshot_metrics()
            .get_gauge("libsql_server_stream_handles")
            .unwrap_or(0.0);
        assert_eq!(open as usize, expected, "streams open on the server");
    }
}

/// libsql-server expires a stream that no request used for 10 seconds.
const LONGER_THAN_STREAM_EXPIRY: Duration = Duration::from_secs(11);

/// The rows of `t`. It stops at the first row of the answer, which outside a
/// transaction costs nothing: the rows arrived whole.
async fn count(conn: &Connection) -> libsql::Result<i64> {
    let mut rows = conn.query("select count(*) from t", ()).await?;
    rows.next().await?.unwrap().get(0)
}

/// Lets the requests that the client sends in the background, to close a
/// stream it is done with, get their answer. A message takes up to 100 ms in
/// the simulation.
async fn settle() {
    tokio::time::sleep(Duration::from_secs(1)).await;
}

#[test]
fn connections_of_a_database_share_tcp_connections() {
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let connector = CountingConnector::default();
        let db = open(&connector).await?;

        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;
        assert_eq!(connector.connects(), 1);

        // A connection per operation, as an application would take them.
        for i in 0..8 {
            let conn = db.connect()?;
            conn.execute("insert into t(x) values (?)", [i]).await?;
            assert_eq!(count(&conn).await?, i + 1);
            let stmt = conn.prepare("select x from t where x = ?").await?;
            let mut rows = stmt.query([i]).await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, i);
        }
        assert_eq!(
            connector.connects(),
            1,
            "every connection reuses the first TCP connection"
        );

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn a_connection_whose_transaction_expired_works_again_once_it_is_ended() {
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = open(&CountingConnector::default()).await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;

        // `BEGIN` as a statement keeps the connection's stream open.
        conn.execute("begin", ()).await?;
        conn.execute("insert into t(x) values (1)", ()).await?;
        tokio::time::sleep(LONGER_THAN_STREAM_EXPIRY).await;

        let err = conn
            .execute("insert into t(x) values (2)", ())
            .await
            .unwrap_err();
        assert!(err.is_stream_expired(), "{err}");
        assert!(err.is_transaction_lost(), "{err}");

        // The rest of the transaction does not run on a new stream, where
        // each statement would be committed on its own.
        assert!(!conn.is_autocommit());
        let err = conn
            .execute("insert into t(x) values (3)", ())
            .await
            .unwrap_err();
        assert!(err.is_transaction_lost(), "{err}");
        let err = conn.execute("commit", ()).await.unwrap_err();
        assert!(err.is_transaction_lost(), "{err}");

        // Before, every later statement failed for ever. Now the connection
        // works again once the transaction is ended.
        assert!(conn.is_autocommit());
        assert_eq!(count(&conn).await?, 0, "the transaction was rolled back");
        conn.execute("insert into t(x) values (4)", ()).await?;
        conn.execute("begin", ()).await?;
        conn.execute("insert into t(x) values (5)", ()).await?;
        conn.execute("commit", ()).await?;
        assert_eq!(count(&conn).await?, 2);
        settle().await;
        assert_open_streams(0);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn a_transaction_whose_stream_expired_fails_and_commits_nothing() {
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = open(&CountingConnector::default()).await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;

        let tx = conn.transaction().await?;
        tx.execute("insert into t(x) values (1)", ()).await?;
        tokio::time::sleep(LONGER_THAN_STREAM_EXPIRY).await;

        let err = tx
            .execute("insert into t(x) values (2)", ())
            .await
            .unwrap_err();
        assert!(err.is_stream_expired(), "{err}");
        // The rest of the transaction must not run on a new stream, where
        // each statement would commit on its own.
        let err = tx
            .execute("insert into t(x) values (3)", ())
            .await
            .unwrap_err();
        assert!(err.is_transaction_lost(), "{err}");
        let err = tx.commit().await.unwrap_err();
        assert!(err.is_transaction_lost(), "{err}");
        assert_eq!(count(&conn).await?, 0);

        // The connection is fine: the transaction can be run again.
        let tx = conn.transaction().await?;
        tx.execute("insert into t(x) values (1)", ()).await?;
        tx.commit().await?;
        assert_eq!(count(&conn).await?, 1);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn a_server_restart_loses_open_transactions_only() {
    const STARTED: usize = 1;
    const RESTARTED: usize = 2;

    let mut sim = sim();
    let tmp = tempdir().unwrap();
    let path: Arc<Path> = tmp.path().to_owned().into();
    sim.host("primary", move || server_at(path.clone()));

    let phase = Arc::new(AtomicUsize::new(0));
    let client_phase = phase.clone();
    sim.client("client", async move {
        let db = open(&CountingConnector::default()).await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;
        conn.execute("insert into t(x) values (1)", ()).await?;
        assert_eq!(count(&conn).await?, 1);
        let prepared = conn.prepare("select max(x) from t").await?;

        // An explicit transaction, and one begun as a statement.
        let tx = conn.transaction().await?;
        tx.execute("insert into t(x) values (2)", ()).await?;
        let sticky = db.connect()?;
        sticky.execute("begin", ()).await?;

        client_phase.store(STARTED, Ordering::SeqCst);
        while client_phase.load(Ordering::SeqCst) != RESTARTED {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Time for the server to listen again.
        tokio::time::sleep(Duration::from_secs(1)).await;

        let err = tx
            .execute("insert into t(x) values (3)", ())
            .await
            .unwrap_err();
        assert!(err.is_invalid_baton(), "{err}");
        let err = tx.commit().await.unwrap_err();
        assert!(err.is_transaction_lost(), "{err}");

        let err = sticky.execute("select 1", ()).await.unwrap_err();
        assert!(err.is_invalid_baton(), "{err}");
        let err = sticky.execute("rollback", ()).await.unwrap_err();
        assert!(err.is_transaction_lost(), "{err}");
        sticky.execute("insert into t(x) values (4)", ()).await?;

        // A connection outside a transaction had nothing on the server to
        // lose: its statements just work.
        assert_eq!(
            count(&conn).await?,
            2,
            "the rows committed before and after"
        );
        conn.execute("insert into t(x) values (5)", ()).await?;
        let mut rows = prepared.query(()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 5);

        Ok(())
    });

    while phase.load(Ordering::SeqCst) != STARTED {
        sim.step().unwrap();
    }
    sim.bounce("primary");
    phase.store(RESTARTED, Ordering::SeqCst);

    sim.run().unwrap();
}

#[test]
fn reset_closes_the_stream_on_the_server() {
    const CONNECTIONS: usize = 4;

    let mut sim = sim();
    sim.host("primary", || server_with_connections(CONNECTIONS));
    sim.client("client", async {
        let db = open(&CountingConnector::default()).await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;
        assert_open_streams(0);

        // `BEGIN` as a statement keeps each connection's stream open.
        let mut conns = Vec::new();
        for _ in 0..CONNECTIONS {
            let conn = db.connect()?;
            conn.execute("begin", ()).await?;
            conns.push(conn);
        }
        conns[0].execute("insert into t(x) values (1)", ()).await?;
        assert_open_streams(CONNECTIONS);

        // Before, `reset` only forgot the streams: they stayed open on the
        // server, each with its database connection, until they expired.
        for conn in &conns {
            conn.reset().await;
        }
        assert_open_streams(0);

        // The server has its connections back, or these would wait for one
        // and fail.
        for conn in &conns {
            assert!(conn.is_autocommit());
            conn.execute("begin", ()).await?;
        }
        for conn in &conns {
            conn.execute("insert into t(x) values (2)", ()).await?;
            conn.execute("commit", ()).await?;
        }
        assert_open_streams(0);
        assert_eq!(
            count(&conn).await?,
            CONNECTIONS as i64,
            "closing the first streams rolled their work back"
        );

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn statements_outside_a_transaction_leave_no_stream() {
    let mut sim = sim();
    // Streams left open, as `query` left one per connection, would use up
    // the server's connections within a few statements.
    sim.host("primary", || server_with_connections(2));
    sim.client("client", async {
        let db = open(&CountingConnector::default()).await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;

        for i in 0..50 {
            let conn = db.connect()?;
            conn.execute("insert into t(x) values (?)", [i]).await?;
            assert_eq!(count(&conn).await?, i + 1);

            let stmt = conn.prepare("select x from t where x = ?").await?;
            let mut rows = stmt.query([i]).await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, i);

            let mut rows = conn
                .query("update t set x = x where x = ? returning x", [i])
                .await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, i);

            conn.execute_batch("select 1; select 2").await?;
            conn.execute_transactional_batch("update t set x = x; select 1")
                .await?;

            assert_open_streams(0);
        }

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn an_idle_connection_keeps_working() {
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let connector = CountingConnector::default();
        let db = open(&connector).await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;
        assert_eq!(count(&conn).await?, 0);

        // Before, the `query` above left a stream that the server expired
        // meanwhile, and every statement after the pause failed.
        tokio::time::sleep(LONGER_THAN_STREAM_EXPIRY).await;

        assert_eq!(count(&conn).await?, 0);
        conn.execute("insert into t(x) values (1)", ()).await?;
        let stmt = conn.prepare("select x from t").await?;
        tokio::time::sleep(LONGER_THAN_STREAM_EXPIRY).await;
        let mut rows = stmt.query(()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);

        assert_eq!(connector.connects(), 1, "on the TCP connection it had");

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn transactions_run_beside_plain_statements() {
    let mut sim = sim();
    sim.host("primary", || server_with_connections(3));
    sim.client("client", async {
        let db = open(&CountingConnector::default()).await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;

        let tx = conn.transaction().await?;
        tx.execute("insert into t(x) values (1)", ()).await?;
        assert_open_streams(1);

        // Plain statements on the same connection, and on another, do not
        // touch the transaction's stream, nor see what it has not committed.
        let other = db.connect()?;
        for conn in [&conn, &other] {
            for _ in 0..10 {
                assert_eq!(count(conn).await?, 0);
            }
        }
        let mut rows = tx.query("select count(*) from t", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
        while rows.next().await?.is_some() {}
        assert_open_streams(1);

        // A second transaction beside the first one.
        let reader = other
            .transaction_with_behavior(TransactionBehavior::ReadOnly)
            .await?;
        assert_eq!(count(&reader).await?, 0);
        assert_open_streams(2);
        reader.commit().await?;

        tx.commit().await?;
        assert_open_streams(0);
        assert_eq!(count(&conn).await?, 1);
        assert_eq!(count(&other).await?, 1);

        // A transaction that is dropped is rolled back, and its stream closed.
        let tx = conn.transaction().await?;
        tx.execute("insert into t(x) values (2)", ()).await?;
        drop(tx);
        settle().await;
        assert_open_streams(0);
        assert_eq!(count(&conn).await?, 1);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn clones_of_a_connection_run_statements_at_the_same_time() {
    const TASKS: i64 = 16;

    let mut sim = even_sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let connector = CountingConnector::default();
        let db = open(&connector).await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;
        conn.execute("insert into t(x) values (0)", ()).await?;
        assert_eq!(connector.connects(), 1);

        let tasks = (0..TASKS).map(|i| {
            let conn = conn.clone();
            async move {
                let mut rows = conn.query("select ?1 + count(*) from t", [i]).await?;
                let value: i64 = rows.next().await?.unwrap().get(0)?;
                libsql::Result::Ok(value)
            }
        });
        let values = futures::future::try_join_all(tasks).await?;

        assert_eq!(values, (1..=TASKS).collect::<Vec<_>>());
        // HTTP/1 carries one request at a time per TCP connection, so this is
        // how many statements were in flight at once. Before, the statements
        // of a connection waited for each other on its one stream.
        assert_eq!(connector.connects(), TASKS as usize);
        assert_open_streams(0);

        // The TCP connections stay with the client: the next burst opens none.
        let tasks = (0..TASKS).map(|_| {
            let conn = conn.clone();
            async move { conn.execute("update t set x = x + 1", ()).await }
        });
        futures::future::try_join_all(tasks).await?;
        assert_eq!(connector.connects(), TASKS as usize);
        let mut rows = conn.query("select x from t", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, TASKS);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn a_connection_counts_the_changes_of_its_own_statements() {
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = open(&CountingConnector::default()).await?;
        let conn = db.connect()?;
        conn.execute("create table t(id integer primary key, x integer)", ())
            .await?;

        // Each statement runs on a stream of its own; the connection keeps
        // the counters.
        assert_eq!(conn.execute("insert into t(x) values (1)", ()).await?, 1);
        assert_eq!(conn.last_insert_rowid(), 1);
        assert_eq!(conn.changes(), 1);

        let other = db.connect()?;
        other
            .execute("insert into t(x) values (2), (3), (4)", ())
            .await?;
        assert_eq!(other.last_insert_rowid(), 4);
        assert_eq!(other.changes(), 3);
        // Another connection's statements do not show.
        assert_eq!(conn.last_insert_rowid(), 1);
        assert_eq!(conn.changes(), 1);

        let mut rows = conn
            .query("insert into t(x) values (5) returning id", ())
            .await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 5);
        assert_eq!(conn.last_insert_rowid(), 5);

        assert_eq!(conn.execute("update t set x = 0", ()).await?, 5);
        assert_eq!(conn.changes(), 5);
        assert_eq!(conn.total_changes(), 7);
        assert!(conn.is_autocommit());

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn streamed_rows_hold_a_stream_only_while_they_are_read() {
    // Few enough to fit in the simulated socket's buffer while they are not
    // read: turmoil has no flow control, and panics when the buffer is full.
    const ROWS: i64 = 40;

    let mut sim = sim();
    sim.host("primary", || server_with_connections(2));
    sim.client("client", async {
        let db = open(&CountingConnector::default()).await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;
        conn.execute(
            "insert into t(x) select value from generate_series(1, ?)",
            [ROWS],
        )
        .await?;

        for _ in 0..5 {
            // Read to the end.
            let mut rows = conn.query_stream("select x from t order by x", ()).await?;
            assert_eq!(rows.column_name(0), Some("x"));
            let mut sum = 0;
            while let Some(row) = rows.next().await? {
                sum += row.get::<i64>(0)?;
                // Other statements do not wait for the rows.
                if sum == 1 {
                    assert_open_streams(1);
                    assert_eq!(count(&conn).await?, ROWS);
                }
            }
            assert_eq!(sum, ROWS * (ROWS + 1) / 2);
            settle().await;
            assert_open_streams(0);

            // Dropped after the first row.
            let mut rows = conn.query_stream("select x from t order by x", ()).await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
            drop(rows);
            settle().await;
            assert_open_streams(0);
        }

        // A statement that fails leaves nothing either.
        assert!(conn.query_stream("select nope from t", ()).await.is_err());
        settle().await;
        assert_open_streams(0);

        // In a transaction the rows are read from the transaction's stream.
        let tx = conn.transaction().await?;
        tx.execute("delete from t where x > 2", ()).await?;
        let mut rows = tx.query_stream("select x from t order by x", ()).await?;
        let mut seen = Vec::new();
        while let Some(row) = rows.next().await? {
            seen.push(row.get::<i64>(0)?);
        }
        assert_eq!(seen, [1, 2]);
        assert_open_streams(1);
        tx.rollback().await?;
        assert_eq!(count(&conn).await?, ROWS);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn statements_work_again_after_a_network_partition() {
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let connector = CountingConnector::default();
        let db = open(&connector).await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;
        conn.execute("insert into t(x) values (1)", ()).await?;

        turmoil::partition("client", "primary");
        let lost = tokio::time::timeout(Duration::from_secs(5), count(&conn)).await;
        assert!(lost.is_err(), "no answer through the partition");

        turmoil::repair("client", "primary");
        // Nothing of the connection is stuck on the request that got no
        // answer: no stream, and the HTTP client opens a new TCP connection.
        assert_eq!(count(&conn).await?, 1);
        conn.execute("insert into t(x) values (2)", ()).await?;
        assert_eq!(count(&conn).await?, 2);
        assert_eq!(connector.connects(), 2);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn a_burst_opens_no_more_tcp_connections_than_the_limit() {
    const LIMIT: usize = 4;
    const TASKS: i64 = 64;

    let mut sim = even_sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let connector = CountingConnector::default();
        let db = Builder::new_remote(URL.to_string(), String::new())
            .connector(connector.clone())
            .max_concurrent_requests(LIMIT)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;

        // Without the limit this opens a TCP connection per task (see
        // `clones_of_a_connection_run_statements_at_the_same_time`), each
        // with its handshake, and asks the server for as many database
        // connections.
        let tasks = (0..TASKS).map(|i| {
            let db = &db;
            async move {
                let conn = db.connect()?;
                conn.execute("insert into t(x) values (?)", [i]).await?;
                let stats = db.stats().unwrap();
                assert!(stats.in_flight <= LIMIT, "{stats:?}");
                let mut rows = conn.query("select x from t where x = ?", [i]).await?;
                let value: i64 = rows.next().await?.unwrap().get(0)?;
                libsql::Result::Ok(value)
            }
        });
        let values = futures::future::try_join_all(tasks).await?;

        assert_eq!(values, (0..TASKS).collect::<Vec<_>>());
        // Exactly the limit because here every TCP connection takes the same
        // time to open. When they do not, the HTTP client can open a few
        // more while its pool is cold: a request that gets a connection
        // another request just gave back leaves its own connect to finish
        // in the background.
        assert_eq!(connector.connects(), LIMIT);
        assert_open_streams(0);
        let stats = db.stats().unwrap();
        assert_eq!(stats.max_concurrent_requests, Some(LIMIT));
        assert_eq!(stats.connects, LIMIT as u64);
        assert_eq!(stats.requests, 1 + 2 * TASKS as u64);
        assert_eq!((stats.in_flight, stats.waiting, stats.retries), (0, 0, 0));

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn a_transaction_holds_a_slot_until_it_ends() {
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = Builder::new_remote(URL.to_string(), String::new())
            .connector(CountingConnector::default())
            .max_concurrent_requests(2)
            .acquire_timeout(Duration::from_secs(1))
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;

        let tx1 = conn
            .transaction_with_behavior(TransactionBehavior::ReadOnly)
            .await?;
        let tx2 = conn
            .transaction_with_behavior(TransactionBehavior::ReadOnly)
            .await?;
        assert_open_streams(2);
        let stats = db.stats().unwrap();
        assert_eq!((stats.in_flight, stats.open_transactions), (2, 2));
        // Their own statements go on.
        assert_eq!(count(&tx1).await?, 0);

        // Each keeps a stream open on the server, so they count between
        // their requests too: a statement outside them has to wait.
        let before = tokio::time::Instant::now();
        let err = count(&conn).await.unwrap_err();
        assert!(err.is_acquire_timeout(), "{err}");
        assert_eq!(before.elapsed(), Duration::from_secs(1));
        assert_eq!(db.stats().unwrap().waiting, 0);

        tx1.commit().await?;
        assert_eq!(count(&conn).await?, 0);

        drop(tx2);
        settle().await;
        assert_open_streams(0);
        let stats = db.stats().unwrap();
        assert_eq!((stats.in_flight, stats.open_transactions), (0, 0));

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn a_statement_the_busy_server_refused_is_sent_once_more() {
    let mut sim = sim();
    // The server waits a second for its one database connection, then
    // answers `429`.
    sim.host("primary", || server_with_connections(1));
    sim.client("client", async {
        let db = open(&CountingConnector::default()).await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;

        // The transaction's stream has the connection.
        let tx = conn.transaction().await?;
        tx.execute("insert into t(x) values (1)", ()).await?;

        // Refused twice: the error is returned.
        let err = conn
            .execute("insert into t(x) values (2)", ())
            .await
            .unwrap_err();
        assert!(err.is_server_busy(), "{err}");
        assert_eq!(db.stats().unwrap().retries, 1);

        // Refused once, and the connection is free when it is sent again:
        // the caller sees no error. A write can be sent twice here, because
        // the server opened no stream for the first one, so it never ran.
        let (inserted, committed) =
            tokio::join!(conn.execute("insert into t(x) values (3)", ()), async {
                tokio::time::sleep(Duration::from_millis(1500)).await;
                tx.commit().await
            });
        committed?;
        assert_eq!(inserted?, 1);
        assert_eq!(db.stats().unwrap().retries, 2);
        assert_eq!(count(&conn).await?, 2);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn nothing_is_sent_again_when_retry_is_off() {
    let mut sim = sim();
    sim.host("primary", || server_with_connections(1));
    sim.client("client", async {
        let db = Builder::new_remote(URL.to_string(), String::new())
            .connector(CountingConnector::default())
            .retry(false)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;
        let tx = conn.transaction().await?;
        let requests = db.stats().unwrap().requests;

        let err = count(&conn).await.unwrap_err();

        assert!(err.is_server_busy(), "{err}");
        let stats = db.stats().unwrap();
        assert_eq!((stats.requests - requests, stats.retries), (1, 0));
        tx.rollback().await?;

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn stats_tell_what_the_connections_do() {
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = open(&CountingConnector::default()).await?;
        let stats = db.stats().unwrap();
        assert_eq!(stats.max_concurrent_requests, Some(16), "the default");
        assert_eq!((stats.connects, stats.requests), (0, 0));

        // Connecting sends nothing.
        let conn = db.connect()?;
        assert_eq!(db.stats().unwrap().requests, 0);

        conn.execute("create table t(x integer)", ()).await?;
        assert_eq!(count(&conn).await?, 0);
        let stats = db.stats().unwrap();
        assert_eq!((stats.connects, stats.requests), (1, 2));
        assert_eq!((stats.in_flight, stats.open_transactions), (0, 0));

        let tx = conn.transaction().await?;
        tx.execute("insert into t(x) values (1)", ()).await?;
        let stats = db.stats().unwrap();
        assert_eq!((stats.in_flight, stats.open_transactions), (1, 1));
        tx.commit().await?;

        let stats = db.stats().unwrap();
        assert_eq!((stats.connects, stats.requests), (1, 5));
        assert_eq!((stats.in_flight, stats.open_transactions), (0, 0));
        assert_eq!((stats.waiting, stats.retries), (0, 0));

        // Only a remote database has them.
        let local = Database::open_in_memory()?;
        assert_eq!(local.stats(), None);

        Ok(())
    });

    sim.run().unwrap();
}

/// A response that is not read to its end costs the TCP connection it is on:
/// the HTTP client can only close it. So nothing but `query_stream` may
/// answer with rows that are read as they are asked for.
#[test]
fn rows_left_unread_do_not_cost_the_tcp_connection() {
    const ROWS: i64 = 40;
    const TIMES: i64 = 10;

    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let connector = CountingConnector::default();
        let db = open(&connector).await?;
        let conn = db.connect()?;
        conn.execute_batch("create table t(x integer); create table log(x integer)")
            .await?;
        conn.execute(
            "insert into t(x) select value from generate_series(1, ?)",
            [ROWS],
        )
        .await?;

        for i in 0..TIMES {
            // In a transaction: one row of many, then writes.
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .await?;
            let mut rows = tx
                .query("select x from t where x > ? order by x", [0])
                .await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
            drop(rows);
            // The rows are not looked at at all.
            tx.query("select x from t", ()).await?;
            // A prepared statement.
            let mut stmt = tx.prepare("select x from t where x > ? order by x").await?;
            let mut rows = stmt.query([1]).await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 2);
            drop(rows);
            assert_eq!(stmt.query_row([2]).await?.get::<i64>(0)?, 3);
            // A statement that fails.
            assert!(tx.query("select nope from t", ()).await.is_err());
            tx.execute("update t set x = x where x = 1", ()).await?;
            tx.execute("insert into log(x) values (?)", [i]).await?;
            tx.commit().await?;

            // Outside one.
            let mut rows = conn.query("select x from t order by x", ()).await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
            drop(rows);
            conn.query("select 1", ()).await?;
            let mut stmt = conn
                .prepare("select x from t where x > ? order by x")
                .await?;
            let mut rows = stmt.query([1]).await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 2);
            drop(rows);
            assert_eq!(stmt.query_row([2]).await?.get::<i64>(0)?, 3);
            assert!(conn.query("select nope from t", ()).await.is_err());
            assert!(conn
                .execute("insert into nope values (1)", ())
                .await
                .is_err());
            conn.execute_batch("select x from t; select x from log")
                .await?;

            // `begin` as a statement.
            conn.execute("begin immediate", ()).await?;
            let mut rows = conn.query("select x from t order by x", ()).await?;
            assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
            drop(rows);
            conn.execute("commit", ()).await?;
        }

        assert_eq!(connector.connects(), 1);
        let mut rows = conn.query("select count(*) from log", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, TIMES);
        settle().await;
        assert_open_streams(0);
        assert_eq!(connector.connects(), 1);

        Ok(())
    });

    sim.run().unwrap();
}

/// Where a prepared statement runs is decided when it runs. Decided at
/// `prepare`, a statement prepared before `begin` closed the transaction's
/// stream, which rolled back what the transaction had done so far.
#[test]
fn a_prepared_statement_runs_where_the_connection_is_now() {
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = open(&CountingConnector::default()).await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;
        let other = db.connect()?;

        // Prepared outside a transaction, run inside one.
        let mut select = conn.prepare("select count(*) from t").await?;
        let insert = conn.prepare("insert into t(x) values (?)").await?;
        conn.execute("begin", ()).await?;
        conn.execute("insert into t(x) values (1)", ()).await?;
        assert_eq!(select.query_row(()).await?.get::<i64>(0)?, 1);
        assert_eq!(insert.execute([2]).await?, 1);
        assert!(!conn.is_autocommit());
        assert_eq!(count(&other).await?, 0, "not committed yet");
        conn.execute("insert into t(x) values (3)", ()).await?;
        conn.execute("commit", ()).await?;
        assert_eq!(count(&other).await?, 3, "all of it");

        // Prepared inside a transaction, run after it.
        let tx = conn.transaction().await?;
        let mut select = tx.prepare("select count(*) from t").await?;
        let insert = tx.prepare("insert into t(x) values (?)").await?;
        insert.execute([4]).await?;
        tx.commit().await?;
        assert_eq!(select.query_row(()).await?.get::<i64>(0)?, 4);
        assert_eq!(insert.execute([5]).await?, 1);
        assert_eq!(count(&other).await?, 5);
        let stats = db.stats().unwrap();
        assert_eq!((stats.in_flight, stats.open_transactions), (0, 0));
        settle().await;
        assert_open_streams(0);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn a_request_the_server_does_not_answer_times_out() {
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = Builder::new_remote(URL.to_string(), String::new())
            .connector(CountingConnector::default())
            .max_concurrent_requests(1)
            .request_timeout(Duration::from_secs(3))
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;
        let tx = conn.transaction().await?;
        tx.execute("insert into t(x) values (1)", ()).await?;

        // Nothing gets through, and nothing says so.
        turmoil::hold("client", "primary");
        let before = tokio::time::Instant::now();
        let err = tx
            .execute("insert into t(x) values (2)", ())
            .await
            .unwrap_err();
        assert!(err.is_request_timeout(), "{err}");
        assert_eq!(before.elapsed(), Duration::from_secs(3));
        turmoil::release("client", "primary");

        // The transaction is given up, and its place given back.
        let err = tx.commit().await.unwrap_err();
        assert!(err.is_transaction_lost(), "{err}");
        settle().await;
        let stats = db.stats().unwrap();
        assert_eq!((stats.in_flight, stats.open_transactions), (0, 0));

        // The request may still arrive, as it does here. Then the stream
        // has a baton the client never saw, so the client cannot close it:
        // the server rolls the transaction back when the stream expires.
        tokio::time::sleep(LONGER_THAN_STREAM_EXPIRY).await;
        assert_open_streams(0);
        conn.execute("insert into t(x) values (3)", ()).await?;
        assert_eq!(count(&conn).await?, 1, "nothing of the transaction");

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn over_http2_a_burst_shares_one_tcp_connection() {
    const TASKS: i64 = 64;

    // Messages take any time up to 100 ms: over HTTP/1.1 that is when the
    // client opens more connections than it needs.
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let connector = CountingConnector::default();
        let db = Builder::new_remote(URL.to_string(), String::new())
            .connector(connector.clone())
            .http2_prior_knowledge(true)
            .build()
            .await?;
        // A burst on a cold pool: nothing was sent yet.
        assert_eq!(connector.connects(), 0);

        let tasks = (0..TASKS).map(|i| {
            let db = &db;
            async move {
                let conn = db.connect()?;
                let mut rows = conn.query("select ? + 1", [i]).await?;
                let value: i64 = rows.next().await?.unwrap().get(0)?;
                libsql::Result::Ok(value)
            }
        });
        let values = futures::future::try_join_all(tasks).await?;
        assert_eq!(values, (1..=TASKS).collect::<Vec<_>>());
        assert_eq!(connector.connects(), 1);

        // And with writes, on the warm connection.
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;
        let tasks = (0..TASKS).map(|i| {
            let db = &db;
            async move {
                let conn = db.connect()?;
                conn.execute("insert into t(x) values (?)", [i]).await?;
                let stats = db.stats().unwrap();
                assert!(stats.in_flight <= 16, "{stats:?}");
                libsql::Result::Ok(())
            }
        });
        futures::future::try_join_all(tasks).await?;
        assert_eq!(count(&conn).await?, TASKS);

        assert_eq!(connector.connects(), 1);
        let stats = db.stats().unwrap();
        assert_eq!(stats.http2, Some(true));
        assert_eq!((stats.connects, stats.retries), (1, 0));
        assert_eq!(stats.requests, 2 * TASKS as u64 + 2);
        assert_open_streams(0);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn over_http2_transactions_run_beside_plain_statements() {
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let connector = CountingConnector::default();
        let db = Builder::new_remote(URL.to_string(), String::new())
            .connector(connector.clone())
            .http2_prior_knowledge(true)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;

        let tx1 = conn.transaction().await?;
        let tx2 = conn
            .transaction_with_behavior(TransactionBehavior::ReadOnly)
            .await?;
        tx1.execute("insert into t(x) values (1)", ()).await?;
        // All at once, on the one connection.
        let (in_tx1, in_tx2, outside, streamed) =
            tokio::join!(count(&tx1), count(&tx2), count(&conn), async {
                let mut rows = conn.query_stream("select 1", ()).await?;
                rows.next().await?.unwrap().get::<i64>(0)
            });
        assert_eq!((in_tx1?, in_tx2?, outside?, streamed?), (1, 0, 0, 1));
        // Once the stream of the streamed rows is closed.
        settle().await;
        assert_open_streams(2);
        tx1.commit().await?;
        tx2.rollback().await?;
        assert_eq!(count(&conn).await?, 1);

        // A query whose rows are not read, in a transaction and outside.
        let tx = conn.transaction().await?;
        tx.query("select x from t", ()).await?;
        tx.commit().await?;
        conn.query("select x from t", ()).await?;
        // Streamed rows dropped early cost one stream of the connection,
        // not the connection.
        conn.execute(
            "insert into t(x) select value from generate_series(2, 40)",
            (),
        )
        .await?;
        let mut rows = conn.query_stream("select x from t order by x", ()).await?;
        assert_eq!(rows.next().await?.unwrap().get::<i64>(0)?, 1);
        drop(rows);
        settle().await;
        assert_eq!(count(&conn).await?, 40);

        assert_eq!(connector.connects(), 1);
        assert_eq!(db.stats().unwrap().http2, Some(true));
        assert_open_streams(0);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn over_http2_statements_work_again_after_a_server_restart() {
    const STARTED: usize = 1;
    const RESTARTED: usize = 2;

    let mut sim = sim();
    let tmp = tempdir().unwrap();
    let path: Arc<Path> = tmp.path().to_owned().into();
    sim.host("primary", move || server_at(path.clone()));

    let phase = Arc::new(AtomicUsize::new(0));
    let client_phase = phase.clone();
    sim.client("client", async move {
        let connector = CountingConnector::default();
        let db = Builder::new_remote(URL.to_string(), String::new())
            .connector(connector.clone())
            .http2_prior_knowledge(true)
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;
        conn.execute("insert into t(x) values (1)", ()).await?;
        let tx = conn.transaction().await?;
        tx.execute("insert into t(x) values (2)", ()).await?;
        assert_eq!(connector.connects(), 1);

        client_phase.store(STARTED, Ordering::SeqCst);
        while client_phase.load(Ordering::SeqCst) != RESTARTED {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Time for the server to listen again.
        tokio::time::sleep(Duration::from_secs(1)).await;

        // The one connection went with the server. A statement that reads
        // is sent again if it was sent into the dead connection.
        assert_eq!(count(&conn).await?, 1);
        assert_eq!(connector.connects(), 2);
        conn.execute("insert into t(x) values (3)", ()).await?;
        // The transaction is lost, and says so.
        let err = tx
            .execute("insert into t(x) values (4)", ())
            .await
            .unwrap_err();
        assert!(err.is_transaction_lost(), "{err}");
        assert_eq!(count(&conn).await?, 2);
        assert_eq!(connector.connects(), 2);

        Ok(())
    });

    while phase.load(Ordering::SeqCst) != STARTED {
        sim.step().unwrap();
    }
    sim.bounce("primary");
    phase.store(RESTARTED, Ordering::SeqCst);

    sim.run().unwrap();
}

#[test]
fn over_http2_an_idle_connection_is_closed_and_replaced() {
    let mut sim = sim();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let connector = CountingConnector::default();
        let db = Builder::new_remote(URL.to_string(), String::new())
            .connector(connector.clone())
            .http2_prior_knowledge(true)
            .pool_idle_timeout(Duration::from_secs(5))
            .build()
            .await?;
        let conn = db.connect()?;
        conn.execute("create table t(x integer)", ()).await?;

        // Used within the timeout, the connection stays.
        for _ in 0..4 {
            tokio::time::sleep(Duration::from_secs(3)).await;
            assert_eq!(count(&conn).await?, 0);
        }
        assert_eq!(connector.connects(), 1);

        // Left alone for longer, it is closed, and the next statement
        // opens another.
        tokio::time::sleep(Duration::from_secs(8)).await;
        conn.execute("insert into t(x) values (1)", ()).await?;
        assert_eq!(count(&conn).await?, 1);
        assert_eq!(connector.connects(), 2);

        Ok(())
    });

    sim.run().unwrap();
}
