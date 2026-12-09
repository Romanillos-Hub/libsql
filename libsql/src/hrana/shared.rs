//! What the connections of one remote database share besides the HTTP
//! client: the limit on requests in flight, and the counters behind
//! `Database::stats`.

use crate::hrana::{HranaError, Result};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// How long to wait before the one retry of a request that the server
/// refused because it was busy.
pub(crate) const RETRY_BUSY_AFTER: Duration = Duration::from_millis(100);

/// What the connections of a remote `Database` are doing, and have done
/// since the database was built. See `Database::stats`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RemoteStats {
    /// The limit on `in_flight`, if there is one: see
    /// `Builder::max_concurrent_requests`.
    pub max_concurrent_requests: Option<usize>,
    /// Streams that are open on the server or being opened: requests
    /// waiting for their response, plus the streams kept open between
    /// requests by transactions and by rows being read with
    /// `Connection::query_stream`.
    pub in_flight: usize,
    /// Requests waiting for `in_flight` to drop below the limit.
    pub waiting: usize,
    /// Transactions opened with `Connection::transaction` and not yet
    /// committed, rolled back or dropped. They are part of `in_flight`.
    pub open_transactions: usize,
    /// TCP connections the HTTP client has opened to the server. One
    /// that stays low while `requests` grows means they are being reused.
    pub connects: u64,
    /// HTTP requests sent, retries included.
    pub requests: u64,
    /// Requests sent a second time after the first try failed: see
    /// `Builder::retry`.
    pub retries: u64,
    /// Whether the requests go over HTTP/2, where they share one TCP
    /// connection (`Some(true)`), or over HTTP/1.1, where each request in
    /// flight needs a connection of its own (`Some(false)`). `None` before
    /// the first connection, when it is not known yet what the server
    /// speaks, and without `Builder::http2(true)`: then it is left to each
    /// connection, which is HTTP/1.1 with the connector of this crate. See
    /// `Builder::http2`.
    pub http2: Option<bool>,
}

const HTTP1: u8 = 1;
const HTTP2: u8 = 2;

#[derive(Debug, Default)]
pub struct Shared {
    limiter: Option<Limiter>,
    /// Send a request again, once, when that cannot run a statement twice.
    retry: bool,
    /// How long a request may take.
    request_timeout: Option<Duration>,
    /// Whether the client speaks HTTP/2: `UNKNOWN` until its first
    /// connection, then `HTTP1` or `HTTP2`.
    protocol: std::sync::atomic::AtomicU8,
    connects: AtomicU64,
    requests: AtomicU64,
    retries: AtomicU64,
    in_flight: AtomicUsize,
    waiting: AtomicUsize,
    open_transactions: AtomicUsize,
}

#[derive(Debug)]
struct Limiter {
    max: usize,
    /// Tokio's semaphore hands out permits in the order they were asked for.
    semaphore: Arc<Semaphore>,
    acquire_timeout: Option<Duration>,
}

impl Shared {
    /// `max_concurrent_requests`: `None` or `Some(0)` for no limit.
    pub(crate) fn new(
        max_concurrent_requests: Option<usize>,
        acquire_timeout: Option<Duration>,
        retry: bool,
    ) -> Self {
        let limiter = max_concurrent_requests
            .filter(|max| *max > 0)
            .map(|max| Limiter {
                max,
                semaphore: Arc::new(Semaphore::new(max)),
                acquire_timeout,
            });
        Shared {
            limiter,
            retry,
            ..Default::default()
        }
    }

    pub(crate) fn with_request_timeout(mut self, request_timeout: Option<Duration>) -> Self {
        self.request_timeout = request_timeout;
        self
    }

    pub(crate) fn retry(&self) -> bool {
        self.retry
    }

    pub(crate) fn request_timeout(&self) -> Option<Duration> {
        self.request_timeout
    }

    pub(crate) fn set_http2(&self, http2: bool) {
        let protocol = if http2 { HTTP2 } else { HTTP1 };
        self.protocol.store(protocol, Ordering::Relaxed);
    }

    pub(crate) fn count_connect(&self) {
        self.connects.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn count_request(&self) {
        self.requests.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn count_retry(&self) {
        self.retries.fetch_add(1, Ordering::Relaxed);
    }

    /// Waits for room for one more stream: a request in flight, or a stream
    /// that stays open on the server (a transaction, rows being streamed).
    /// The room is taken until the [`Slot`] is dropped.
    pub(crate) async fn acquire(self: &Arc<Self>, transaction: bool) -> Result<Slot> {
        let permit = match &self.limiter {
            None => None,
            Some(limiter) => Some(self.permit(limiter).await?),
        };
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        if transaction {
            self.open_transactions.fetch_add(1, Ordering::Relaxed);
        }
        Ok(Slot {
            shared: self.clone(),
            transaction,
            _permit: permit,
        })
    }

    async fn permit(&self, limiter: &Limiter) -> Result<OwnedSemaphorePermit> {
        // Free right now, as it mostly is: no timer, no queue.
        if let Ok(permit) = limiter.semaphore.clone().try_acquire_owned() {
            return Ok(permit);
        }
        self.waiting.fetch_add(1, Ordering::Relaxed);
        // Also when the caller gives up and drops this future.
        let _waiting = Decrement(&self.waiting);
        let acquire = limiter.semaphore.clone().acquire_owned();
        let permit = match limiter.acquire_timeout {
            None => acquire.await,
            Some(timeout) => tokio::time::timeout(timeout, acquire)
                .await
                .map_err(|_| HranaError::AcquireTimeout(timeout, limiter.max))?,
        };
        Ok(permit.expect("the semaphore is never closed"))
    }

    pub(crate) fn stats(&self) -> RemoteStats {
        RemoteStats {
            max_concurrent_requests: self.limiter.as_ref().map(|l| l.max),
            in_flight: self.in_flight.load(Ordering::Relaxed),
            waiting: self.waiting.load(Ordering::Relaxed),
            open_transactions: self.open_transactions.load(Ordering::Relaxed),
            connects: self.connects.load(Ordering::Relaxed),
            requests: self.requests.load(Ordering::Relaxed),
            retries: self.retries.load(Ordering::Relaxed),
            http2: match self.protocol.load(Ordering::Relaxed) {
                HTTP1 => Some(false),
                HTTP2 => Some(true),
                _ => None,
            },
        }
    }
}

struct Decrement<'a>(&'a AtomicUsize);

impl Drop for Decrement<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Room for one stream, given back when dropped.
#[derive(Debug)]
pub struct Slot {
    shared: Arc<Shared>,
    transaction: bool,
    _permit: Option<OwnedSemaphorePermit>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.shared.in_flight.fetch_sub(1, Ordering::Relaxed);
        if self.transaction {
            self.shared
                .open_transactions
                .fetch_sub(1, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod test {
    use super::Shared;
    use crate::hrana::HranaError;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    fn limited(max: usize, acquire_timeout: Option<Duration>) -> Arc<Shared> {
        Arc::new(Shared::new(Some(max), acquire_timeout, true))
    }

    #[tokio::test]
    async fn no_more_slots_than_the_limit_are_taken_at_once() {
        let shared = limited(2, Some(Duration::from_millis(20)));

        let first = shared.acquire(false).await.unwrap();
        let _second = shared.acquire(true).await.unwrap();
        let stats = shared.stats();
        assert_eq!(stats.max_concurrent_requests, Some(2));
        assert_eq!(stats.in_flight, 2);
        assert_eq!(stats.open_transactions, 1);

        let err = shared.acquire(false).await.unwrap_err();
        assert!(
            matches!(err, HranaError::AcquireTimeout(_, 2)),
            "the third waits, and gives up after the timeout: {err}"
        );
        assert_eq!(shared.stats().waiting, 0);

        drop(first);
        let _third = shared.acquire(false).await.unwrap();
        assert_eq!(shared.stats().in_flight, 2);
    }

    #[tokio::test]
    async fn waiters_get_their_slot_in_the_order_they_asked() {
        let shared = limited(1, None);
        let held = shared.acquire(false).await.unwrap();

        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for i in 0..5 {
            let (waiter, order) = (shared.clone(), order.clone());
            tasks.push(tokio::spawn(async move {
                let _slot = waiter.acquire(false).await.unwrap();
                order.lock().unwrap().push(i);
                tokio::task::yield_now().await;
            }));
            // Let the task reach the queue before the next one starts.
            while shared.stats().waiting <= i {
                tokio::task::yield_now().await;
            }
        }
        assert_eq!(shared.stats().waiting, 5);

        drop(held);
        for task in tasks {
            task.await.unwrap();
        }

        assert_eq!(*order.lock().unwrap(), [0, 1, 2, 3, 4]);
        let stats = shared.stats();
        assert_eq!((stats.in_flight, stats.waiting), (0, 0));
    }

    #[tokio::test]
    async fn a_waiter_that_gives_up_leaves_the_queue() {
        let shared = limited(1, None);
        let held = shared.acquire(false).await.unwrap();

        let waiter = tokio::spawn({
            let shared = shared.clone();
            async move { shared.acquire(false).await.map(|_| ()) }
        });
        while shared.stats().waiting == 0 {
            tokio::task::yield_now().await;
        }
        waiter.abort();
        let _ = waiter.await;
        assert_eq!(shared.stats().waiting, 0);

        // Its place does not take the slot when one is free.
        drop(held);
        let _slot = shared.acquire(false).await.unwrap();
    }

    #[tokio::test]
    async fn without_a_limit_nobody_waits() {
        for shared in [
            Arc::new(Shared::new(None, None, false)),
            Arc::new(Shared::new(Some(0), Some(Duration::ZERO), false)),
        ] {
            let slots = futures::future::try_join_all((0..100).map(|_| shared.acquire(false)))
                .await
                .unwrap();
            let stats = shared.stats();
            assert_eq!(stats.max_concurrent_requests, None);
            assert_eq!(stats.in_flight, 100);
            drop(slots);
            assert_eq!(shared.stats().in_flight, 0);
        }
    }
}
