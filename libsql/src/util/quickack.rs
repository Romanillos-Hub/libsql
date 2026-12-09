//! TCP connections that acknowledge what they receive at once.
//!
//! Some servers write an HTTP/2 response in two steps, the headers and then
//! the body, on a socket that waits for the first to be acknowledged before
//! it sends the second (Nagle's algorithm). The client's kernel delays that
//! acknowledgement, hoping to send it along with data: 40 ms on Linux. So
//! every response arrives 40 ms and a round trip late.
//!
//! `TCP_QUICKACK` turns the delay off, until the kernel turns it on again,
//! which it does on its own: so it is set again after every read. With it
//! the second step waits for a round trip at most, and not at all if the
//! acknowledgement reaches the server before the body is written.
//!
//! Linux and Android only; elsewhere the connections are as they come.

use hyper::client::connect::{Connected, Connection};
use hyper::client::HttpConnector;
use hyper::service::Service;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

/// An [`HttpConnector`] whose connections acknowledge at once, if `enabled`.
#[derive(Clone, Debug)]
pub(crate) struct QuickAckConnector {
    inner: HttpConnector,
    enabled: bool,
}

impl QuickAckConnector {
    pub(crate) fn new(inner: HttpConnector, enabled: bool) -> Self {
        QuickAckConnector { inner, enabled }
    }
}

impl Service<http::Uri> for QuickAckConnector {
    type Response = QuickAckStream;
    type Error = <HttpConnector as Service<http::Uri>>::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, uri: http::Uri) -> Self::Future {
        let connecting = self.inner.call(uri);
        let enabled = self.enabled;
        Box::pin(async move {
            let stream = QuickAckStream {
                tcp: connecting.await?,
                enabled,
            };
            stream.quick_ack();
            Ok(stream)
        })
    }
}

#[derive(Debug)]
pub(crate) struct QuickAckStream {
    tcp: TcpStream,
    enabled: bool,
}

impl QuickAckStream {
    fn quick_ack(&self) {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if self.enabled {
            // Best effort: without it the connection is only slower.
            let _ = socket2::SockRef::from(&self.tcp).set_quickack(true);
        }
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let _ = self.enabled;
    }
}

impl Connection for QuickAckStream {
    fn connected(&self) -> Connected {
        self.tcp.connected()
    }
}

impl AsyncRead for QuickAckStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let read = Pin::new(&mut self.tcp).poll_read(cx, buf);
        if matches!(read, Poll::Ready(Ok(()))) {
            self.quick_ack();
        }
        read
    }
}

impl AsyncWrite for QuickAckStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.tcp).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.tcp).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.tcp.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }
}
