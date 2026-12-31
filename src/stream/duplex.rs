//! A duplex stream suitable for a transport mechanism.
//!
//! This isn't just a plain-old stream, becasue we need to support
//! multiple connect/accept pairs to fully support the server.
//!
//! This is done with a `DuplexClient` and `DuplexIncoming` pair,
//! which produce a new duplex stream for each connection, provided via
//! the `Connect` and `Accept` traits.
//!
//! Using the connect and accept parts manually can be a bit tricky, since
//! the single process must be polling the accept trait in order for the
//! connect trait to suceed.
//!
//! To use these by hand, you will have to poll the accept and the connect futures
//! together, like so:
//! ```
//! # use chateau::stream::duplex::{self, DuplexClient};
//! # use chateau::server::conn::AcceptExt;
//! # async fn demo_duplex() {
//! let (client, incoming) = duplex::pair();
//!
//! let (client_conn, server_conn) = tokio::try_join!(client.connect(1024), incoming.accept()).unwrap();
//!
//! # }
//! ```

use core::fmt;
use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};

use pin_project::pin_project;
use tokio::io::{AsyncRead, AsyncWrite};
use tracing::debug;

#[cfg(feature = "client")]
use crate::client::pool::PoolableStream;

use crate::info::{self, HasConnectionInfo, HasTlsConnectionInfo};

#[cfg(feature = "server")]
use crate::server::conn::Accept;

/// Address (blank) for a duplex stream
#[derive(Default, Clone, PartialEq, Eq, Hash)]
pub struct DuplexAddr {
    _priv: (),
}

impl fmt::Debug for DuplexAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DuplexAddr")
    }
}

impl DuplexAddr {
    /// Create a new duplex address
    pub fn new() -> Self {
        Self { _priv: () }
    }
}

impl fmt::Display for DuplexAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "duplex")
    }
}

impl info::Address for DuplexAddr {}

type ConnectionInfo = info::ConnectionInfo<DuplexAddr>;

/// A duplex stream transports data entirely in memory within the tokio runtime.
#[derive(Debug)]
#[pin_project]
pub struct DuplexStream {
    #[pin]
    inner: tokio::io::DuplexStream,
    info: ConnectionInfo,
}

impl HasConnectionInfo for DuplexStream {
    type Addr = DuplexAddr;

    fn info(&self) -> ConnectionInfo {
        self.info.clone()
    }
}

impl HasTlsConnectionInfo for DuplexStream {
    fn tls_info(&self) -> Option<&info::TlsConnectionInfo> {
        None
    }
}

impl DuplexStream {
    /// Create a new duplex stream pair.
    ///
    /// The stream will be created with a buffer, and the `name` and `protocol` will be used to
    /// create the connection info. Normally, this method is not needed, an you should prefer
    /// using [`DuplexClient`] and [`DuplexIncoming`] together to create a client/server pair of duplex streams.
    pub fn new(max_buf_size: usize) -> (Self, Self) {
        let (a, b) = tokio::io::duplex(max_buf_size);
        let info = info::ConnectionInfo::duplex().map(|_| DuplexAddr::new());
        (
            DuplexStream {
                inner: a,
                info: info.clone(),
            },
            DuplexStream { inner: b, info },
        )
    }
}

#[cfg(feature = "client")]
impl PoolableStream for DuplexStream {
    fn can_share(&self) -> bool {
        false
    }
}

impl AsyncRead for DuplexStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        self.project().inner.poll_read(cx, buf)
    }
}

impl AsyncWrite for DuplexStream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<Result<usize, std::io::Error>> {
        self.project().inner.poll_write(cx, buf)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        self.project().inner.poll_flush(cx)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        self.project().inner.poll_shutdown(cx)
    }
}

/// Client for connecting to a duplex server
///
/// This is a wrapper around a tokio channel, which is used to send
/// and recieve data between multiple clients and a server.
#[derive(Debug, Clone)]
pub struct DuplexClient {
    sender: tokio::sync::mpsc::Sender<DuplexConnectionRequest>,
}

impl DuplexClient {
    /// Connect to the other half of this duplex setup.
    ///
    /// The `max_buf_size` is the maximum size of the buffer used for the stream.
    pub async fn connect(&self, max_buf_size: usize) -> Result<DuplexStream, io::Error> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let request = DuplexConnectionRequest::new(tx, max_buf_size);
        self.sender
            .send(request)
            .await
            .map_err(|_| io::ErrorKind::ConnectionReset)?;
        Ok(rx.await.map_err(|_| io::ErrorKind::ConnectionReset)?)
    }
}

/// Gets sent to server to create connection
struct DuplexConnectionRequest {
    ack: tokio::sync::oneshot::Sender<DuplexStream>,
    max_buf_size: usize,
}

impl DuplexConnectionRequest {
    fn new(ack: tokio::sync::oneshot::Sender<DuplexStream>, max_buf_size: usize) -> Self {
        Self { ack, max_buf_size }
    }

    /// Tell waiting clients that the connection has been established
    fn ack(self, max_buf_size: Option<usize>) -> Result<DuplexStream, io::Error> {
        let max_buf_size = match max_buf_size {
            Some(size) => std::cmp::min(size, self.max_buf_size),
            None => self.max_buf_size,
        };

        let (tx, rx) = DuplexStream::new(max_buf_size);
        self.ack
            .send(tx)
            .map_err(|_| io::ErrorKind::ConnectionReset)?;
        Ok(rx)
    }
}

/// Stream of incoming connections, which implements the `Accept` trait.
///
/// This can be treated as a stream:
/// ```
/// # use chateau::stream::duplex::{self, DuplexClient};
/// use futures::TryStreamExt;
/// # async fn demo_duplex() {
/// let (client, mut incoming) = duplex::pair();
///
/// let (client_conn, server_conn) = tokio::try_join!(client.connect(1024), incoming.try_next()).unwrap();
/// assert!(server_conn.is_some());
/// # }
/// ```
#[derive(Debug)]
pub struct DuplexIncoming {
    receiver: tokio::sync::mpsc::Receiver<DuplexConnectionRequest>,
    max_buf_size: Option<usize>,
}

impl DuplexIncoming {
    fn new(receiver: tokio::sync::mpsc::Receiver<DuplexConnectionRequest>) -> Self {
        Self {
            receiver,
            max_buf_size: None,
        }
    }

    /// Set the maximum buffer size for incoming connections
    pub fn with_max_buf_size(mut self, max_buf_size: usize) -> Self {
        self.max_buf_size = Some(max_buf_size);
        self
    }
}

/// Once every [`DuplexClient`] is dropped, no more connections can arrive, and accepting
/// returns a [`BrokenPipe`](io::ErrorKind::BrokenPipe) error.
#[cfg(feature = "server")]
impl Accept for DuplexIncoming {
    type Connection = DuplexStream;
    type Error = io::Error;

    fn poll_accept(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::Connection, Self::Error>> {
        loop {
            if let Some(request) = ready!(self.receiver.poll_recv(cx)) {
                if let Ok(stream) = request
                    .ack(self.max_buf_size)
                    .inspect_err(|error| debug!("accept client error: {error}"))
                {
                    return Poll::Ready(Ok(stream));
                }
            } else {
                // Not `ConnectionReset`, which an accept policy takes to mean that a
                // single connection was abandoned, and so tries to accept again.
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "all duplex clients were dropped",
                )));
            }
        }
    }
}

impl futures::Stream for DuplexIncoming {
    type Item = Result<DuplexStream, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(request) = ready!(self.receiver.poll_recv(cx)) {
                if let Ok(stream) = request
                    .ack(self.max_buf_size)
                    .inspect_err(|error| debug!("accept client error: {error}"))
                {
                    return Poll::Ready(Some(Ok(stream)));
                }
            } else {
                return Poll::Ready(None);
            }
        }
    }
}

/// Create a new duplex client and incoming pair.
///
/// The client can be cloned and re-used cheaply, and the incoming provides
/// a stream of incoming duplex connections.
pub fn pair() -> (DuplexClient, DuplexIncoming) {
    let (sender, receiver) = tokio::sync::mpsc::channel(32);
    (DuplexClient { sender }, DuplexIncoming::new(receiver))
}

#[cfg(test)]
mod test {

    #[tokio::test]
    async fn test_duplex() {
        use super::*;
        use futures::StreamExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (client, incoming) = pair();
        let mut incoming = incoming.fuse();

        let (mut client_stream, mut server_stream) =
            tokio::try_join!(client.connect(1024), async {
                incoming.next().await.unwrap()
            })
            .unwrap();

        let mut buf = [0u8; 1024];

        tokio::try_join!(
            client_stream.write_all(b"hello"),
            server_stream.read_exact(&mut buf[..5])
        )
        .unwrap();

        assert_eq!(&buf[..5], b"hello");

        tokio::try_join!(
            server_stream.write_all(b"world"),
            client_stream.read_exact(&mut buf[..5])
        )
        .unwrap();

        assert_eq!(&buf[..5], b"world");
    }

    // These tests poll by hand with `now_or_never`, so they need no runtime,
    // and a future which never resolves fails the test instead of hanging it.

    /// Start a connection attempt, then drop it before the server accepts it.
    fn abandon_connect(client: &super::DuplexClient) {
        use futures::FutureExt;

        // A single poll queues the request, which then waits for the server.
        assert!(client.connect(1024).now_or_never().is_none());
    }

    /// Poll the `Accept` implementation once.
    #[cfg(feature = "server")]
    fn try_accept(
        incoming: &mut super::DuplexIncoming,
    ) -> Option<Result<super::DuplexStream, std::io::Error>> {
        use crate::server::conn::Accept;
        use futures::FutureExt;
        use std::pin::Pin;

        std::future::poll_fn(|cx| Pin::new(&mut *incoming).poll_accept(cx)).now_or_never()
    }

    #[cfg(feature = "server")]
    #[test]
    fn accept_skips_abandoned_connections() {
        use futures::FutureExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let (client, mut incoming) = super::pair();
        abandon_connect(&client);
        abandon_connect(&client);

        let mut connect = std::pin::pin!(client.connect(1024));
        assert!(connect.as_mut().now_or_never().is_none());

        let mut server_stream = try_accept(&mut incoming)
            .expect("accept is ready")
            .expect("accept succeeds");
        let mut client_stream = connect
            .now_or_never()
            .expect("connect is ready")
            .expect("connect succeeds");

        // The accepted stream belongs to the client which is still waiting.
        client_stream
            .write_all(b"hello")
            .now_or_never()
            .expect("write is ready")
            .unwrap();
        let mut buf = [0u8; 5];
        server_stream
            .read_exact(&mut buf)
            .now_or_never()
            .expect("read is ready")
            .unwrap();
        assert_eq!(&buf, b"hello");
    }

    #[cfg(feature = "server")]
    #[test]
    fn accept_waits_after_abandoned_connection() {
        use futures::FutureExt;

        let (client, mut incoming) = super::pair();
        abandon_connect(&client);

        assert!(try_accept(&mut incoming).is_none());

        // A later client still gets through.
        let mut connect = std::pin::pin!(client.connect(1024));
        assert!(connect.as_mut().now_or_never().is_none());
        assert!(try_accept(&mut incoming).expect("accept is ready").is_ok());
        assert!(connect.now_or_never().expect("connect is ready").is_ok());
    }

    #[cfg(feature = "server")]
    #[test]
    fn accept_errors_when_clients_are_gone() {
        use crate::server::{AcceptAction, AcceptPolicy, DefaultAcceptPolicy};

        let (client, mut incoming) = super::pair();
        abandon_connect(&client);
        drop(client);

        let error = try_accept(&mut incoming)
            .expect("accept is ready")
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);

        // The error is permanent, so a server must stop instead of retrying.
        assert_eq!(
            DefaultAcceptPolicy::default().on_error(&error),
            AcceptAction::Fail
        );
    }

    #[test]
    fn stream_skips_abandoned_connections() {
        use futures::{FutureExt, StreamExt};

        let (client, mut incoming) = super::pair();
        abandon_connect(&client);
        abandon_connect(&client);

        let mut connect = std::pin::pin!(client.connect(1024));
        assert!(connect.as_mut().now_or_never().is_none());

        let accepted = incoming.next().now_or_never().expect("next is ready");
        assert!(accepted.expect("stream is open").is_ok());
        assert!(connect.now_or_never().expect("connect is ready").is_ok());
    }

    #[test]
    fn stream_ends_when_clients_are_gone() {
        use futures::{FutureExt, StreamExt};

        let (client, mut incoming) = super::pair();
        abandon_connect(&client);
        drop(client);

        let next = incoming.next().now_or_never().expect("next is ready");
        assert!(next.is_none());
    }
}
