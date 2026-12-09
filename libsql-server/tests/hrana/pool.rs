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
use libsql::{Builder, Connection, Database};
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

async fn open(connector: &CountingConnector) -> libsql::Result<Database> {
    Builder::new_remote("http://primary:8080".to_string(), String::new())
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

/// The rows of `t`, with the response read to its end: only then can the HTTP
/// client reuse the connection.
async fn count(conn: &Connection) -> libsql::Result<i64> {
    let mut rows = conn.query("select count(*) from t", ()).await?;
    let count = rows.next().await?.unwrap().get(0)?;
    while rows.next().await?.is_some() {}
    Ok(count)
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

        for i in 0..8 {
            let conn = db.connect()?;
            conn.execute("insert into t(x) values (?)", [i]).await?;
        }
        assert_eq!(count(&conn).await?, 8);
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
fn a_connection_works_again_after_its_stream_expired() {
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

        // Before, every later statement failed with the same error.
        assert!(conn.is_autocommit());
        conn.execute("insert into t(x) values (3)", ()).await?;
        assert_eq!(count(&conn).await?, 1, "the transaction was rolled back");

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
        sticky.execute("insert into t(x) values (4)", ()).await?;

        assert_eq!(
            count(&conn).await?,
            2,
            "the rows committed before and after"
        );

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
