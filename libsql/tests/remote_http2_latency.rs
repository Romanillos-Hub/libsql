//! What a request over HTTP/2 costs in time against a server that writes
//! its response in two steps, the headers and then the body, on a socket
//! with Nagle's algorithm on: the second step waits for the client's
//! acknowledgement of the first, and the client's kernel delays that by
//! 40 ms. Seen against a CDN edge, where every query took 40 ms and a round
//! trip longer than over HTTP/1.1. The client's connections therefore ask
//! the kernel to acknowledge at once (`TCP_QUICKACK`, see
//! `src/util/quickack.rs`), which this test would notice the loss of.
//!
//! Over the loopback interface, which delays acknowledgements like any
//! other. Linux only: so is `TCP_QUICKACK`.
#![cfg(all(feature = "remote", feature = "tls", target_os = "linux"))]

use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const BODY: &str = r#"{"baton":null,"base_url":null,"results":[{"type":"ok","response":{"type":"batch","result":{"step_results":[{"cols":[],"rows":[],"affected_row_count":0,"last_insert_rowid":null}],"step_errors":[null]}}},{"type":"ok","response":{"type":"close"}}]}"#;

/// How the server splits its response into writes.
#[derive(Clone, Copy, Debug)]
enum Split {
    /// `HEADERS`, then `DATA` with `END_STREAM`.
    HeadersThenBody,
    /// `HEADERS` and `DATA`, then an empty `DATA` with `END_STREAM`.
    BodyThenEnd,
}

/// An HTTP/2 server, by hand, that leaves Nagle's algorithm on and answers
/// every request with `BODY`, in two writes.
async fn serve(mut io: TcpStream, split: Split) {
    const DATA: u8 = 0;
    const HEADERS: u8 = 1;
    const SETTINGS: u8 = 4;
    const END_STREAM: u8 = 1;
    const END_HEADERS: u8 = 4;
    const ACK: u8 = 1;

    let mut preface = [0; 24];
    if io.read_exact(&mut preface).await.is_err() {
        return;
    }
    io.write_all(&[0, 0, 0, SETTINGS, 0, 0, 0, 0, 0])
        .await
        .unwrap();
    loop {
        let mut header = [0; 9];
        if io.read_exact(&mut header).await.is_err() {
            return;
        }
        let length = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
        let (kind, flags) = (header[3], header[4]);
        let stream = &header[5..9];
        let mut payload = vec![0; length];
        io.read_exact(&mut payload).await.unwrap();

        if kind == SETTINGS && flags & ACK == 0 {
            io.write_all(&[0, 0, 0, SETTINGS, ACK, 0, 0, 0, 0])
                .await
                .unwrap();
        }
        if !matches!(kind, DATA | HEADERS) || flags & END_STREAM == 0 {
            continue;
        }

        // `:status: 200`, from the static table.
        let mut headers = vec![0, 0, 1, HEADERS, END_HEADERS];
        headers.extend_from_slice(stream);
        headers.push(0x88);
        let length = (BODY.len() as u32).to_be_bytes();
        let ends = matches!(split, Split::HeadersThenBody);
        let mut data = vec![length[1], length[2], length[3], DATA, ends as u8];
        data.extend_from_slice(stream);
        data.extend_from_slice(BODY.as_bytes());
        let mut end = vec![0, 0, 0, DATA, END_STREAM];
        end.extend_from_slice(stream);

        let (first, second) = match split {
            Split::HeadersThenBody => (headers, data),
            Split::BodyThenEnd => ([headers, data].concat(), end),
        };
        io.write_all(&first).await.unwrap();
        tokio::task::yield_now().await;
        io.write_all(&second).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_response_written_in_two_steps_does_not_wait_for_a_delayed_ack() {
    for split in [Split::HeadersThenBody, Split::BodyThenEnd] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((io, _)) = listener.accept().await {
                tokio::spawn(serve(io, split));
            }
        });
        // The connector is the crate's own.
        let db = libsql::Builder::new_remote(format!("http://127.0.0.1:{port}"), String::new())
            .http2_prior_knowledge(true)
            .build()
            .await
            .unwrap();
        let query = || async {
            let conn = db.connect().unwrap();
            let sent = Instant::now();
            conn.query("select 1", ()).await.unwrap();
            sent.elapsed()
        };
        // Opens the connection.
        query().await;

        let mut times = Vec::new();
        for _ in 0..15 {
            times.push(query().await);
        }

        // A delayed acknowledgement is 40 ms. The median, for the machine
        // may be busy with other tests.
        times.sort();
        assert!(times[7] < Duration::from_millis(20), "{split:?}: {times:?}");
        let stats = db.stats().unwrap();
        assert_eq!((stats.http2, stats.connects), (Some(true), 1));
    }
}
