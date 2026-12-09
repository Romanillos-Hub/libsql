# libSQL API for Rust

[![Crates.io][crates-badge]][crates-url]
[![MIT licensed][mit-badge]][mit-url]

[crates-badge]: https://img.shields.io/crates/v/libsql.svg
[crates-url]: https://crates.io/crates/libsql
[mit-badge]: https://img.shields.io/badge/license-MIT-blue.svg
[mit-url]: https://github.com/libsql/libsql/blob/main/LICENSE.md

This repository contains the libSQL API for Rust.

## This fork: `libsql-remote-pooled`

RomanillosHub's fork of the `libsql` crate: upstream 0.10.0 plus the changes
below, all of them to **remote** databases (`Builder::new_remote`, Hrana over
HTTP). Local databases, embedded replicas and synced databases behave as
upstream.

The library keeps its name, so only `Cargo.toml` changes:

```toml
libsql = { package = "libsql-remote-pooled", version = "0.10.0-hub.1" }
```

The version is the upstream version it is based on plus a revision:
`0.10.0-hub.1`, `0.10.0-hub.2`... It is a pre-release for Cargo, so it has to
be written in full.

### What differs from upstream, and why

Each item is one commit, small enough to send upstream.

| Change | Before | Upstream |
|---|---|---|
| A query's response is read to its end. | `query` left the last chunk unread, so the HTTP client closed the TCP connection: a new TCP + TLS handshake per query. | [#2300], [#2301] |
| One HTTP client per `Database`, shared by its connections. | `Database::connect()` built a new client, so connections shared no open TCP connections: a handshake per connection. | |
| A stream the server lost is forgotten, with typed errors. | After 10 idle seconds (`STREAM_EXPIRED`) or a server restart ("invalid baton") a `Connection` failed every later call. | [#985] |
| `Connection::reset()` closes the stream on the server. | It only forgot the stream, which stayed open on the server until it expired; enough of those and the server answers `429`. | |
| Statements outside a transaction leave no stream on the server. | `query` cost two round trips (`describe`, then a cursor) and left a stream open; the statements of a connection ran one at a time. | |
| A limit on concurrent requests, safe retries and `Database::stats()`. | A burst opened one TCP connection per statement. | fork only |
| `query` never leaves a response half read, in a transaction either; a transaction is never carried on outside its stream; requests time out. | A `query` in a transaction whose rows were not all read cost the TCP connection. After `BEGIN` as a statement, a lost stream let the rest of the transaction run and commit statement by statement. A hung connection waited for ever. | fork only |
| HTTP/2 on request (`http2(true)`), when the server offers it: all requests share one TCP connection. | Over HTTP/1.1 each request in flight needs its own connection: a burst of 16 statements cost 16 TLS handshakes. | fork only |

[#985]: https://github.com/tursodatabase/libsql/issues/985
[#2300]: https://github.com/tursodatabase/libsql/issues/2300
[#2301]: https://github.com/tursodatabase/libsql/pull/2301

### HTTP/2

Off by default; `http2(true)` turns it on. Then, on `https://`, the client
offers HTTP/2 in the TLS handshake (ALPN) and speaks it if the server picks
it. Every request of the `Database` goes over one TCP connection, however
many are in flight: a burst costs one handshake instead of one per request,
the server's limit on concurrent streams is respected (requests over it
wait on the connection), and rows from `query_stream` that are dropped
early give up a stream of the connection, not the connection.

It falls back to HTTP/1.1, where everything is as before, when:

- the server does not pick HTTP/2 in the handshake;
- the URL is `http://`: without TLS nothing negotiates. For a server known
  to speak HTTP/2 over plain TCP (libsql-server does), set
  `http2_prior_knowledge(true)`;
- you pass your own `connector` and it does not negotiate HTTP/2.

What the server picked is decided on the database's first connection and
shown by `Database::stats().http2`.

**Why it is off by default.** Whether HTTP/2 is faster depends on the
server and on the traffic. Measured against Bunny Database (TLS, 17 ms
round trip, `SELECT 1`, warm connection):

| | One query at a time | 64 queries at once, cold | TCP connections for it all |
|---|---|---|---|
| HTTP/1.1 | about 20 ms | 370 ms | 60 |
| HTTP/2, 0.10.0-hub.2 before the fix below | about 77 ms | 222 ms | 2 |
| `curl --http2`, same server | 18 ms and 45 ms, by turns | | 1 |
| `curl --http1.1`, same server | 16 to 19 ms | | 1 |

So that server answers a lone request over HTTP/2 a round trip late every
other time, whatever the client, and HTTP/1.1 never. Bursts are where
HTTP/2 wins: one handshake instead of sixteen. Turn it on when requests
come in bursts or connections are expensive, and measure.

The 77 ms were this client's: 40 ms and a round trip more on every request.
A server that writes the response headers and the body in two steps, on a
socket that holds the second until the first is acknowledged (Nagle's
algorithm), waits for the client's kernel, which delays acknowledgements by
40 ms when it has nothing to send. On Linux the connections of a database
with HTTP/2 now ask the kernel to acknowledge at once (`TCP_QUICKACK`, set
again after every read): against a server like that on the loopback
interface, 41 ms a request became less than 1 ms
(`tests/remote_http2_latency.rs`). What is left is the server's own round
trip, as `curl` pays it. Not measured against Bunny Database yet.

The one connection is closed after `pool_idle_timeout` (20 s) without a
request, and the next request opens it again. A server that keeps idle
connections for longer lets you raise that, and save the handshake after
quiet times.

When an HTTP/2 server refuses a request before processing it (`RST_STREAM`
with `REFUSED_STREAM`, or a `GOAWAY` that leaves the request out, as servers
send when they restart or rotate connections), the request is sent again
once, 100 ms later, whatever it is: the protocol says it did not run. Only
when that is the answer to the request: a response that begins and is then
cut short, by whatever, is a lost connection. A connection that just dies
is another matter too: as over HTTP/1.1, only a statement outside a
transaction that only reads is sent again.

What that means when using it:

- **No pool is needed.** Keep the `Database` and call `db.connect()` for each
  operation: it allocates a handle and sends nothing. All connections share
  the HTTP client's open TCP connections.
- **Outside a transaction** a statement is one HTTP request that opens a
  stream on the server, runs and closes it. Nothing is left to expire while
  the application is idle or to lose when the server restarts, and clones of
  a `Connection` run statements at the same time.
- **`query` returns all its rows at once**, in a transaction too, so reading
  only the first one is fine. `Connection::query_stream` reads them from the
  server as they are asked for, when a result may not fit in memory. Read
  those to the end: rows from `query_stream` that are dropped early cost the
  TCP connection their response is on (the next request opens a new one),
  because the rest of the response cannot be skipped. Nothing else is lost.
- **A transaction** (`Connection::transaction`) has a stream of its own, as
  before. The server drops it after 10 seconds without a request, or when it
  restarts: the next statement then fails with an error for which
  `Error::is_transaction_lost()` is true, and so does every one after it,
  `commit` included. Nothing was committed; run the transaction again.
- `changes()`, `total_changes()` and `last_insert_rowid()` belong to the
  `Connection` the statement was called on.
- Use `Connection::transaction`, not `BEGIN` as a statement. `BEGIN` still
  works, on a stream the connection keeps until `COMMIT` or `ROLLBACK`, but
  then the connection must not be shared. If the server loses that stream,
  the transaction's statements fail (`is_transaction_lost()`) until its
  `COMMIT` or `ROLLBACK`, which fails too, or `reset()`; then the connection
  works again. Upstream it failed for ever.
- **A transaction, and rows from `query_stream`, hold one of the
  `max_concurrent_requests`** until they end. A task that holds one and then
  needs another (a statement on another connection, a second transaction)
  can find them all held by tasks doing the same; each then waits until
  `acquire_timeout` and fails. Run a transaction's statements on the
  transaction.
- **`HranaError` has new variants and is now `#[non_exhaustive]`**, and the
  text of some errors changed (`api error: ...` became `stream expired: ...`
  or `invalid baton: ...` for those two answers of the server). Code that
  matches on the enum or on the text needs a look; the `Error::is_*`
  methods below are the stable way to tell.

### Settings of a remote database

On `Builder::new_remote(url, token)`, before `.build()`:

| Setting | Default | What it does |
|---|---|---|
| `max_concurrent_requests(n)` | 16 | Requests in flight at once, counting open transactions and rows being read with `query_stream`. The rest wait their turn, first come, first served. `0`: no limit. |
| `acquire_timeout(duration)` | 10 s | How long a request waits for its turn before failing (`Error::is_acquire_timeout()`). |
| `request_timeout(duration)` | 30 s | How long the server may take to answer a request (for `query_stream`: to send the first rows). Then the request fails (`Error::is_request_timeout()`), and is never sent again: the server may have run it. A transaction it belonged to is given up; if the request still arrives, the server keeps the transaction, and its locks, until its stream expires. |
| `retry(bool)` | `true` | Send a request a second time when that cannot run a statement twice: after `429 Too Many Requests` for a request that opens its stream, after a lost connection for a statement outside a transaction that only reads, and when an HTTP/2 server says it did not process the request (`REFUSED_STREAM`, `GOAWAY`). Never a write that may have reached the server. |
| `pool_idle_timeout(duration)` | 20 s | How long an idle TCP connection is kept. Set it below the idle timeout of the server or of the proxy in front of it. |
| `pool_max_idle_per_host(n)` | `max_concurrent_requests` | How many idle TCP connections are kept. Over HTTP/2 there is one. `0` keeps none, over HTTP/2 too: every request then opens its own connection. |
| `http2(bool)` | `false` | `true`: speak HTTP/2 if the server picks it in the TLS handshake. `false`: HTTP/1.1, as upstream. See [HTTP/2](#http2) for which to choose. |
| `http2_prior_knowledge(bool)` | `false` | Speak HTTP/2 from the first byte, whatever is negotiated: for a server known to accept it, also over `http://`. |
| `http2_keep_alive_interval(duration)` | 30 s | How often to send an HTTP/2 `PING` while requests are in flight, to notice a connection that died without a word. `Duration::ZERO`: never. |
| `http2_keep_alive_timeout(duration)` | 10 s | How long to wait for the answer to a `PING` before closing the connection. |
| `http2_keep_alive_while_idle(bool)` | `false` | `PING` also with no request in flight. Off because an idle connection is closed after `pool_idle_timeout` anyway, and servers may take such pings for abuse. |

`Database::stats()` returns `in_flight`, `waiting`, `open_transactions`,
`connects`, `requests`, `retries` and `http2`, for health checks and metrics.

Errors of a remote connection can be told apart with `Error::is_stream_expired()`,
`is_invalid_baton()`, `is_transaction_lost()`, `is_server_busy()`,
`is_acquire_timeout()`, `is_request_timeout()` and `is_not_processed()`.

### What the client assumes about the server

The typed errors, and the one retry of a write, come from how libsql-server
answers. Against another server of the protocol, check these:

| The server answers | The client takes it as | And |
|---|---|---|
| `429`, any body | `is_server_busy()` | sends the request again once, if it opens its stream. libsql-server answers 429 only before it runs anything. If your server, or a proxy in front of it, can answer 429 for a request it has started to run, build the database with `retry(false)`. |
| `400`, JSON body with `"code": "STREAM_EXPIRED"` | `is_stream_expired()` | forgets the stream; its transaction is lost. |
| `400`, plain text `Received an invalid baton`, `Received a baton that has already been used` or `Stream for this baton was closed` | `is_invalid_baton()` | the same. |
| HTTP/2 `RST_STREAM` with `REFUSED_STREAM`, or `GOAWAY` with a last stream id below the request's | `is_not_processed()` | sends the request again once, writes and transaction statements included. This is what the protocol says (RFC 9113, 6.8 and 8.7); a server or proxy that sends either after it has started on a request, or passed it on, breaks it, and can make a write run twice: check this for a proxy or CDN edge in front of the database, or set `retry(false)`. Only as the answer to the request: after response headers neither is taken to mean anything. |
| anything else that is not `200` | an `api error` | nothing: no retry, the stream is kept. Safe, but a connection in a `BEGIN`-as-a-statement transaction whose stream the server lost fails until `reset()`, as upstream. |

The table is `STREAM_EXPIRED_CODE` and `INVALID_BATON_BODIES` in
`src/hrana/mod.rs`.

### Tests

- Unit tests with a fake HTTP transport, in `src/hrana/`, and with HTTP/1.1
  and HTTP/2 servers in memory for what depends on the protocol
  (`src/hrana/hyper.rs`).
- Integration tests against an in-process libsql-server on a simulated
  network, in `../libsql-server/tests/hrana/pool.rs`:
  `cargo test -p libsql-server --test tests hrana::`.
- The HTTP/2 negotiation against a TLS server on the loopback interface, in
  `src/database/builder.rs`, and what a response written in two steps costs,
  in `tests/remote_http2_latency.rs` (Linux).
- Two tests over real sockets, one of them for HTTP/2, ignored unless asked
  for: `tests/remote_sockets.rs` says how to run them.

## Developing

See [DEVELOPING.md](DEVELOPING.md) for more information.

## License

This project is licensed under the [MIT license].

### Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in libSQL by you, shall be licensed as MIT, without any additional
terms or conditions.

[MIT license]: https://github.com/libsql/libsql/blob/main/LICENSE.md
