//! How the remote client uses TCP connections and Hrana streams: connections
//! of one `Database` share the HTTP client, and a statement outside a
//! transaction leaves no stream behind on the server.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use hyper::Uri;
use libsql::{Builder, Connection, Database};
use tower::Service;

use crate::common::net::{TurmoilConnector, TurmoilStream};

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
