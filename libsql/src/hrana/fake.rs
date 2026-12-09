//! A fake HTTP transport for the unit tests of the Hrana client: it records
//! the requests and answers them with the responses queued by the test.

use crate::hrana::shared::{RemoteStats, Shared};
use crate::hrana::{HranaError, HttpBody, HttpSend, Result};
use bytes::Bytes;
use serde_json::{json, Value};
use std::collections::VecDeque;
use futures::future::{pending, ready, Either, Pending, Ready};
use std::sync::{Arc, Mutex};

pub(crate) type FakeStream = HttpBody<futures::stream::Empty<std::io::Result<Bytes>>>;

#[derive(Clone, Debug)]
pub(crate) struct FakeRequest {
    pub(crate) url: String,
    pub(crate) body: Value,
    /// Sent with `HttpSend::oneshot`: nobody waits for its response.
    pub(crate) background: bool,
}

impl FakeRequest {
    pub(crate) fn baton(&self) -> Option<&str> {
        self.body["baton"].as_str()
    }

    /// The `type` of each request of a pipeline body.
    pub(crate) fn kinds(&self) -> Vec<&str> {
        self.body["requests"]
            .as_array()
            .map(|requests| {
                requests
                    .iter()
                    .map(|r| r["type"].as_str().unwrap())
                    .collect()
            })
            .unwrap_or_default()
    }

    pub(crate) fn is_cursor(&self) -> bool {
        self.url.ends_with("/v3/cursor")
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct FakeSender {
    inner: Arc<Mutex<Inner>>,
    shared: Option<Arc<Shared>>,
}

#[derive(Debug, Default)]
struct Inner {
    requests: Vec<FakeRequest>,
    /// `None`: the request never gets an answer.
    responses: VecDeque<Option<Result<String>>>,
}

impl FakeSender {
    /// A sender whose streams share a limit of `max_concurrent_requests`
    /// (waiting at most 20 ms for a slot) and the retry rule.
    pub(crate) fn sharing(max_concurrent_requests: Option<usize>, retry: bool) -> Self {
        FakeSender {
            inner: Default::default(),
            shared: Some(Arc::new(Shared::new(
                max_concurrent_requests,
                Some(std::time::Duration::from_millis(20)),
                retry,
            ))),
        }
    }

    /// Like [`FakeSender::sharing`], with requests given up after
    /// `request_timeout`.
    pub(crate) fn sharing_with_request_timeout(
        max_concurrent_requests: Option<usize>,
        request_timeout: std::time::Duration,
    ) -> Self {
        let shared = Shared::new(
            max_concurrent_requests,
            Some(std::time::Duration::from_millis(20)),
            true,
        );
        FakeSender {
            inner: Default::default(),
            shared: Some(Arc::new(
                shared.with_request_timeout(Some(request_timeout)),
            )),
        }
    }

    pub(crate) fn stats(&self) -> RemoteStats {
        self.shared.as_ref().unwrap().stats()
    }

    /// Queues a request that never gets an answer.
    pub(crate) fn hang(&self) -> &Self {
        self.inner.lock().unwrap().responses.push_back(None);
        self
    }

    /// Queues the body of a `200 OK` response.
    pub(crate) fn respond(&self, body: impl ToString) -> &Self {
        self.push(Ok(body.to_string()))
    }

    /// Queues a failed request.
    pub(crate) fn fail(&self, error: HranaError) -> &Self {
        self.push(Err(error))
    }

    fn push(&self, response: Result<String>) -> &Self {
        self.inner
            .lock()
            .unwrap()
            .responses
            .push_back(Some(response));
        self
    }

    pub(crate) fn requests(&self) -> Vec<FakeRequest> {
        self.inner.lock().unwrap().requests.clone()
    }

    fn record(&self, url: &str, body: &str, background: bool) {
        self.inner.lock().unwrap().requests.push(FakeRequest {
            url: url.to_string(),
            body: serde_json::from_str(body).unwrap(),
            background,
        });
    }
}

impl HttpSend for FakeSender {
    type Stream = FakeStream;
    type Result = Either<Ready<Result<Self::Stream>>, Pending<Result<Self::Stream>>>;

    fn http_send(&self, url: Arc<str>, _auth: Arc<str>, body: String) -> Self::Result {
        self.record(&url, &body, false);
        let response = self
            .inner
            .lock()
            .unwrap()
            .responses
            .pop_front()
            .unwrap_or_else(|| panic!("no response queued for the request {body}"));
        match response {
            Some(response) => {
                Either::Left(ready(response.map(|body| HttpBody::from(Bytes::from(body)))))
            }
            None => Either::Right(pending()),
        }
    }

    fn oneshot(self, url: Arc<str>, _auth: Arc<str>, body: String) {
        self.record(&url, &body, true);
    }

    fn shared(&self) -> Option<Arc<Shared>> {
        self.shared.clone()
    }
}

/// The answer of libsql-server when it has no database connection for a new
/// stream.
pub(crate) fn server_busy() -> HranaError {
    HranaError::from_response(
        429,
        "429 Too Many Requests",
        r#"{"error":"Timed out while opening database connection"}"#,
    )
}

/// A request that got no response.
pub(crate) fn connection_lost() -> HranaError {
    HranaError::Http("connection closed before message completed".to_string())
}

/// The error of libsql-server for a stream that sat idle for too long.
pub(crate) fn stream_expired() -> HranaError {
    HranaError::from_response(
        400,
        "400 Bad Request",
        r#"{"message":"The stream has expired due to inactivity","code":"STREAM_EXPIRED"}"#,
    )
}

/// The error of libsql-server for a baton it did not issue, e.g. after a
/// restart.
pub(crate) fn invalid_baton() -> HranaError {
    HranaError::from_response(400, "400 Bad Request", "Received an invalid baton")
}

/// A pipeline response body with one `ok` result per response.
pub(crate) fn pipeline(baton: Option<&str>, responses: impl IntoIterator<Item = Value>) -> Value {
    let results: Vec<Value> = responses
        .into_iter()
        .map(|response| json!({"type": "ok", "response": response}))
        .collect();
    json!({"baton": baton, "base_url": null, "results": results})
}

pub(crate) fn stmt_result(affected_row_count: u64, last_insert_rowid: Option<i64>) -> Value {
    json!({
        "cols": [{"name": "x", "decltype": null}],
        "rows": [[{"type": "integer", "value": "1"}]],
        "affected_row_count": affected_row_count,
        "last_insert_rowid": last_insert_rowid.map(|id| id.to_string()),
        "replication_index": null,
        "rows_read": 0,
        "rows_written": 0,
        "query_duration_ms": 0.0,
    })
}

pub(crate) fn batch() -> Value {
    batch_of(stmt_result(0, None))
}

pub(crate) fn batch_of(stmt_result: Value) -> Value {
    json!({
        "type": "batch",
        "result": {"step_results": [stmt_result], "step_errors": [null]},
    })
}

pub(crate) fn describe() -> Value {
    json!({
        "type": "describe",
        "result": {
            "params": [],
            "cols": [{"name": "x", "decltype": null}],
            "is_explain": false,
            "is_readonly": true,
        },
    })
}

/// The body of a cursor response with `rows` rows of one integer column `x`.
pub(crate) fn cursor(baton: Option<&str>, rows: i64) -> String {
    let mut lines = vec![
        json!({"baton": baton, "base_url": null}),
        json!({"type": "step_begin", "step": 0, "cols": [{"name": "x"}]}),
    ];
    for i in 1..=rows {
        lines.push(json!({"type": "row", "row": [{"type": "integer", "value": i.to_string()}]}));
    }
    lines.push(json!({"type": "step_end", "affected_row_count": 0, "last_inserted_rowid": null}));
    let mut body = String::new();
    for line in lines {
        body.push_str(&line.to_string());
        body.push('\n');
    }
    body
}

pub(crate) fn execute() -> Value {
    json!({"type": "execute", "result": stmt_result(0, None)})
}

pub(crate) fn autocommit(is_autocommit: bool) -> Value {
    json!({"type": "get_autocommit", "is_autocommit": is_autocommit})
}

pub(crate) fn close() -> Value {
    json!({"type": "close"})
}
