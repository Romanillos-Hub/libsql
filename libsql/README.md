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

[#985]: https://github.com/tursodatabase/libsql/issues/985
[#2300]: https://github.com/tursodatabase/libsql/issues/2300
[#2301]: https://github.com/tursodatabase/libsql/pull/2301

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
| `retry(bool)` | `true` | Send a request a second time when that cannot run a statement twice: after `429 Too Many Requests` for a request that opens its stream, and after a lost connection for a statement outside a transaction that only reads. Never a write that may have reached the server, never inside a transaction. |
| `pool_idle_timeout(duration)` | 20 s | How long an idle TCP connection is kept. Set it below the idle timeout of the server or of the proxy in front of it. |
| `pool_max_idle_per_host(n)` | `max_concurrent_requests` | How many idle TCP connections are kept. |

`Database::stats()` returns `in_flight`, `waiting`, `open_transactions`,
`connects`, `requests` and `retries`, for health checks and metrics.

Errors of a remote connection can be told apart with `Error::is_stream_expired()`,
`is_invalid_baton()`, `is_transaction_lost()`, `is_server_busy()`,
`is_acquire_timeout()` and `is_request_timeout()`.

### What the client assumes about the server

The typed errors, and the one retry of a write, come from how libsql-server
answers. Against another server of the protocol, check these:

| The server answers | The client takes it as | And |
|---|---|---|
| `429`, any body | `is_server_busy()` | sends the request again once, if it opens its stream. libsql-server answers 429 only before it runs anything. If your server, or a proxy in front of it, can answer 429 for a request it has started to run, build the database with `retry(false)`. |
| `400`, JSON body with `"code": "STREAM_EXPIRED"` | `is_stream_expired()` | forgets the stream; its transaction is lost. |
| `400`, plain text `Received an invalid baton`, `Received a baton that has already been used` or `Stream for this baton was closed` | `is_invalid_baton()` | the same. |
| anything else that is not `200` | an `api error` | nothing: no retry, the stream is kept. Safe, but a connection in a `BEGIN`-as-a-statement transaction whose stream the server lost fails until `reset()`, as upstream. |

The table is `STREAM_EXPIRED_CODE` and `INVALID_BATON_BODIES` in
`src/hrana/mod.rs`.

### Tests

- Unit tests with a fake HTTP transport, in `src/hrana/`.
- Integration tests against an in-process libsql-server on a simulated
  network, in `../libsql-server/tests/hrana/pool.rs`:
  `cargo test -p libsql-server --test tests hrana::`.
- One test over real sockets, ignored unless asked for:
  `tests/remote_sockets.rs` says how to run it.

## Developing

See [DEVELOPING.md](DEVELOPING.md) for more information.

## License

This project is licensed under the [MIT license].

### Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in libSQL by you, shall be licensed as MIT, without any additional
terms or conditions.

[MIT license]: https://github.com/libsql/libsql/blob/main/LICENSE.md
