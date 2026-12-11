//! Codec-backed server protocol
//!
//! This protocol uses a [`Framed`] [sink][futures::Sink] and
//! [stream][futures::Stream] to implement the driver for
//! a [`tower::Service`]. Codecs can handle multiplexing or
//! not (i.e. be pipelined), and usually they can be driven
//! over any underlying IO system. HTTP/1 and HTTP/2 could both
//! be implemented as Codecs, though `hyper` does not take
//! this approach.
//!
//! # Integrating Codecs with [tower::Service]
//!
//! Codecs are a useful abstraction, but they don't necessarily fit
//! well with the conventional model for tower Servers and Clients.
//!
//! This module provides a [FramedProtocol] and [FramedConnection]
//! which cooperate with the other protocol and connection abstractions
//! in this library to build services. The [FramedProtocol] can
//! be used with the server builder to create a tower-based Server
//! which appropriately sets up the protocol, drives the inner service
//! to readiness, and uses it to respond to requests.
//!
//! # Multiplexing vs. Pipelining
//!
//! Codecs can be multiplexed or pipelined.
//!
//! A multiplexed codec is one where responses may come in any order,
//! and multiple request response pairs can be handled simultaneously.
//! HTTP/2 is an example of a multiplexed [Codec][tokio_util::codec].
//!
//! A pipelined codec in contrast handles requests in the order that
//! they arrive, and so yields responses in the order that they were
//! requested. Pipelined codecs may still support sending multiple
//! requests over the wire, but they will be handled and returned
//! one-by-one.
//!
//! In either case, all available requests will be polled as futures
//! to make progress. This protocol does set any limit on the number
//! of requests that will be simultaneously polled, other than the
//! heap size availalbe to the program. Therefore, it is important
//! to provide some other concurrency-limiting middleware, like
//! `tower::limit::concurrency::ConcurrencyLimitLayer` to set the maximum number
//! of simultaneously processed requests.
//!
//! # Service errors
//!
//! A codec has no generic way to say that a request failed, so no response is
//! written when the service returns an error. What happens next depends on how
//! responses are matched to requests.
//!
//! On a multiplexed connection, the error is logged and the connection keeps
//! serving other requests. The transport may be shared by many peers (e.g. a
//! UDP socket), so one failed request must not close it. The sender of the
//! failed request gets no reply, and should use a timeout.
//!
//! On a pipelined connection, skipping a response would cause the client to
//! match later responses to the wrong requests, so the connection is closed:
//! responses already being written are flushed, other in-flight requests are
//! dropped, and the connection resolves to the error.
//!
//! To tell the client about a failure, have the service return it as a response.
//!
//! # Read errors
//!
//! By default, an error reading a request closes the connection, since a byte
//! stream usually can't be resynchronized after bad input. Datagram transports
//! are different: each message is independent, and one socket serves many
//! peers. Use [`FramedConnection::skip_read_errors`] there, so that a bad
//! datagram doesn't stop the server.

use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use futures::stream::{FuturesOrdered, FuturesUnordered};
use futures::{Sink, Stream, TryStream};

use tokio::io::{self, AsyncRead, AsyncWrite};
use tokio_util::codec::{Decoder, Encoder, Framed};
use tracing::{debug, trace, warn};

use super::{Connection, Protocol};

/// A protocol for serving framed, codec-based services.
///
/// The generic parameter C is for the Framed codec.
#[derive(Debug, Clone)]
pub struct FramedProtocol<C> {
    codec: C,
    multiplex: bool,
}

impl<C> FramedProtocol<C> {
    /// Create a new framed protocol from a codec
    pub fn new(codec: C, multiplex: bool) -> Self {
        Self { codec, multiplex }
    }
}

impl<S, IO, C, Req> Protocol<S, IO, Req> for FramedProtocol<C>
where
    S: tower::Service<Req> + 'static,
    S::Error: fmt::Display + Into<Box<dyn std::error::Error + Send + Sync>> + From<io::Error>,
    S::Response: Send + 'static,
    C: Decoder<Item = Req, Error = S::Error>
        + Encoder<S::Response, Error = S::Error>
        + Clone
        + 'static,
    IO: AsyncRead + AsyncWrite + 'static,
    Req: 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Connection = FramedConnection<S, Framed<IO, C>, Req>;

    fn serve_connection(&self, stream: IO, service: S) -> Self::Connection {
        FramedConnection::framed(service, stream, self.codec.clone(), self.multiplex)
    }
}

enum PendingTasks<F>
where
    F: Future,
{
    Ordered(FuturesOrdered<F>),
    Unordered(FuturesUnordered<F>),
}

impl<F> PendingTasks<F>
where
    F: Future,
{
    fn new(multiplex: bool) -> Self {
        if multiplex {
            PendingTasks::Unordered(FuturesUnordered::new())
        } else {
            PendingTasks::Ordered(FuturesOrdered::new())
        }
    }

    fn push(&mut self, future: F) {
        match self {
            PendingTasks::Ordered(pending) => pending.push_back(future),
            PendingTasks::Unordered(pending) => pending.push(future),
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            PendingTasks::Ordered(pending) => pending.is_empty(),
            PendingTasks::Unordered(pending) => pending.is_empty(),
        }
    }

    fn is_ordered(&self) -> bool {
        matches!(self, PendingTasks::Ordered(_))
    }

    fn len(&self) -> usize {
        match self {
            PendingTasks::Ordered(pending) => pending.len(),
            PendingTasks::Unordered(pending) => pending.len(),
        }
    }
}

impl<F> Stream for PendingTasks<F>
where
    F: Future,
{
    type Item = F::Output;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match &mut *self {
            PendingTasks::Ordered(pending) => Pin::new(pending).poll_next(cx),
            PendingTasks::Unordered(pending) => Pin::new(pending).poll_next(cx),
        }
    }
}

/// A connection type that uses a Codec to frame
/// reads and writes from a stream.
#[pin_project::pin_project]
pub struct FramedConnection<S, F, Req>
where
    S: tower::Service<Req>,
{
    service: S,
    service_ready: bool,
    #[pin]
    framed: F,
    framed_send_ready: bool,

    #[pin]
    tasks: PendingTasks<S::Future>,
    cancelled: bool,
    /// An error from the service on a pipelined connection, held while the
    /// connection closes.
    failed: Option<S::Error>,
    skip_read_errors: bool,
}

impl<S, F, Req> FramedConnection<S, F, Req>
where
    S: tower::Service<Req>,
{
    /// Create a new codec server
    pub fn new(service: S, framed: F, multiplex: bool) -> Self {
        Self {
            service,
            service_ready: false,
            framed,
            framed_send_ready: false,
            tasks: PendingTasks::new(multiplex),
            cancelled: false,
            failed: None,
            skip_read_errors: false,
        }
    }

    /// Log and skip errors from reading requests, instead of closing the
    /// connection.
    ///
    /// This is meant for datagram transports like UDP. It applies to every
    /// error the stream yields, and the stream must be able to make progress
    /// afterwards. In particular, [`UdpFramed`] keeps its buffer after a
    /// decoding error, so the [`Decoder`] must consume the bad input when it
    /// returns an error, or it will be given the same bytes again.
    ///
    /// [`Framed`] ends its stream after an error, so this does not keep a
    /// connection using it open.
    ///
    /// [`UdpFramed`]: https://docs.rs/tokio-util/latest/tokio_util/udp/struct.UdpFramed.html
    pub fn skip_read_errors(mut self) -> Self {
        self.skip_read_errors = true;
        self
    }

    /// Get the number of in-flight requests for this connection
    pub fn in_flight_requests(&self) -> usize {
        self.tasks.len()
    }
}

impl<S, F, Req> Connection for FramedConnection<S, F, Req>
where
    S: tower::Service<Req>,
{
    fn graceful_shutdown(self: Pin<&mut Self>) {
        *self.project().cancelled = true;
    }
}

impl<S, IO, C, Req> FramedConnection<S, Framed<IO, C>, Req>
where
    S: tower::Service<Req>,
    IO: AsyncRead + AsyncWrite,
{
    /// Create a new framed connection from a service, a stream, and a codec
    pub fn framed(service: S, stream: IO, codec: C, multiplex: bool) -> Self {
        Self::new(service, Framed::new(stream, codec), multiplex)
    }
}

impl<S, F, Req> fmt::Debug for FramedConnection<S, F, Req>
where
    S: tower::Service<Req>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CodecServer").finish()
    }
}

enum ReadAction {
    Spawned,
    Skipped,
    Terminated,
}

impl<S, F, Req> FramedConnection<S, F, Req>
where
    S: tower::Service<Req>,
    S::Error: fmt::Display,
    F: Stream<Item = Result<Req, S::Error>>,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ReadAction, S::Error>> {
        let mut this = self.as_mut().project();

        if !*this.service_ready {
            ready!(this.service.poll_ready(cx))?;
            *this.service_ready = true;
        }

        match ready!(this.framed.as_mut().try_poll_next(cx)) {
            Some(Ok(req)) => {
                let future = this.service.call(req);
                this.tasks.push(future);
                *this.service_ready = false;
                Ok(ReadAction::Spawned).into()
            }

            Some(Err(error)) if *this.skip_read_errors => {
                warn!("Skipping read error: {error}");
                Ok(ReadAction::Skipped).into()
            }
            Some(Err(error)) => {
                debug!("Codec Error");
                Err(error).into()
            }
            None => {
                trace!("Codec Empty");
                Ok(ReadAction::Terminated).into()
            }
        }
    }
}

impl<S, F, Req> FramedConnection<S, F, Req>
where
    S: tower::Service<Req>,
    S::Error: fmt::Display,
    F: Sink<S::Response, Error = S::Error>,
{
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        loop {
            if !self.framed_send_ready {
                let this = self.as_mut().project();
                ready!(this.framed.poll_ready(cx))?;
                *this.framed_send_ready = true;
            }

            let message = match ready!(self.as_mut().project().tasks.try_poll_next(cx)) {
                Some(Ok(message)) => message,
                Some(Err(error)) if self.tasks.is_ordered() => {
                    warn!("Service error, closing pipelined connection: {error}");
                    *self.as_mut().project().failed = Some(error);
                    return Ok(()).into();
                }
                Some(Err(error)) => {
                    warn!("Service error, no response sent: {error}");
                    continue;
                }
                None => {
                    return Ok(()).into();
                }
            };

            let this = self.as_mut().project();
            trace!("Writing response");
            *this.framed_send_ready = false;
            this.framed.start_send(message)?;
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.as_mut().project().framed.poll_close(cx)
    }
}

impl<S, F, Req> Future for FramedConnection<S, F, Req>
where
    S: tower::Service<Req>,
    S::Error: fmt::Display,
    F: Stream<Item = Result<Req, S::Error>> + Sink<S::Response, Error = S::Error>,
{
    type Output = Result<(), S::Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        loop {
            // Write as much as we can before pending.
            if let Poll::Ready(Err(error)) = self.as_mut().poll_write(cx) {
                debug!("write error: {error}");
                return Err(error).into();
            };

            // After a service error on a pipelined connection, flush what has been written, close, and
            // report the error. No more requests are read or responses written.
            if self.failed.is_some() {
                if let Err(error) = ready!(self.as_mut().poll_shutdown(cx)) {
                    debug!("Shutdown error: {error}");
                }
                let error = self.project().failed.take().expect("checked above");
                return Err(error).into();
            }

            // Read and start new tasks only if we are still running.
            if !self.cancelled {
                match self.as_mut().poll_read(cx) {
                    Poll::Ready(Ok(ReadAction::Terminated)) => {
                        trace!("read terminated: cancel");
                        let this = self.as_mut().project();
                        *this.cancelled = true;
                    }

                    Poll::Ready(Ok(ReadAction::Spawned)) => {}
                    Poll::Ready(Ok(ReadAction::Skipped)) => {
                        // Yield, so that a stream which only returns errors
                        // can't starve other tasks.
                        cx.waker().wake_by_ref();
                        ready!(self.as_mut().project().framed.poll_flush(cx)).inspect_err(
                            |error| {
                                debug!(skipped = true, "flush error: {error}");
                            },
                        )?;
                        return Poll::Pending;
                    }
                    Poll::Ready(Err(error)) => {
                        debug!("read error: {error}");
                        return Err(error).into();
                    }
                    Poll::Pending => {
                        ready!(self.as_mut().project().framed.poll_flush(cx)).inspect_err(
                            |error| {
                                debug!(cancelled=?self.cancelled, "flush error: {error}");
                            },
                        )?;
                        return Poll::Pending;
                    }
                }
            } else if self.tasks.is_empty() {
                // Cancelled, flush and close writer.
                return self.as_mut().poll_shutdown(cx);
            } else {
                // Tasks are still running.
                ready!(self.as_mut().project().framed.poll_flush(cx)).inspect_err(|error| {
                    debug!(cancelled=?self.cancelled, "flush error: {error}");
                })?;
                return Poll::Pending;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use futures::future::BoxFuture;
    use futures::{SinkExt as _, StreamExt as _};
    use tokio::io::{
        AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader, DuplexStream,
    };
    use tokio::sync::Notify;
    use tokio_util::codec::{FramedWrite, LinesCodec, LinesCodecError};

    use super::*;
    use crate::framed::Joined;

    /// Echo each line, except for `fail`, which returns an error.
    async fn echo_or_fail(line: String) -> Result<String, LinesCodecError> {
        if line == "fail" {
            return Err(io::Error::other("request failed").into());
        }
        Ok(line)
    }

    /// Serve `input` on a single connection, returning everything written back
    /// before the connection closed, along with the connection's result.
    ///
    /// With `hang_up`, the client closes its side after sending the input.
    /// Otherwise the connection has to close on its own.
    async fn serve(
        input: &str,
        multiplex: bool,
        hang_up: bool,
    ) -> (String, Result<(), LinesCodecError>) {
        let (mut client, server) = tokio::io::duplex(1024);
        let connection = FramedConnection::framed(
            tower::service_fn(echo_or_fail),
            server,
            LinesCodec::new(),
            multiplex,
        );

        client.write_all(input.as_bytes()).await.unwrap();
        if hang_up {
            client.shutdown().await.unwrap();
        }

        let mut output = String::new();
        let exchange = async {
            // The connection is dropped when it resolves, closing the stream.
            tokio::join!(connection, client.read_to_string(&mut output))
        };
        let (result, read) = tokio::time::timeout(Duration::from_secs(1), exchange)
            .await
            .expect("connection should close");
        read.unwrap();

        (output, result)
    }

    #[tokio::test]
    async fn service_error_closes_pipelined_connection() {
        let (output, result) = serve("first\nfail\nthird\n", false, false).await;

        // The response before the failure is delivered, but nothing after it,
        // since it would be read as the response to the failed request.
        assert_eq!(output, "first\n");
        assert!(result.unwrap_err().to_string().contains("request failed"));
    }

    /// Serve a stream which yields an error between two requests.
    async fn serve_with_read_error(skip: bool) -> (Vec<String>, Result<(), LinesCodecError>) {
        let requests = futures::stream::iter([
            Ok("first".to_string()),
            Err(io::Error::other("bad datagram").into()),
            Ok("second".to_string()),
        ]);
        let (tx, rx) = futures::channel::mpsc::unbounded::<String>();
        let responses = tx.sink_map_err(|error| LinesCodecError::from(io::Error::other(error)));

        let mut connection = FramedConnection::new(
            tower::service_fn(echo_or_fail),
            Joined::new(requests, responses),
            true,
        );
        if skip {
            connection = connection.skip_read_errors();
        }

        let result = connection.await;
        (rx.collect().await, result)
    }

    #[tokio::test]
    async fn read_error_closes_connection_by_default() {
        let (responses, result) = serve_with_read_error(false).await;

        assert_eq!(responses, ["first"]);
        assert!(result.unwrap_err().to_string().contains("bad datagram"));
    }

    #[tokio::test]
    async fn read_error_can_be_skipped() {
        let (responses, result) = serve_with_read_error(true).await;

        assert_eq!(responses, ["first", "second"]);
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn response_is_flushed_while_read_errors_are_skipped() {
        let (client, server) = tokio::io::duplex(1024);
        // One request, followed by a stream which never stops failing.
        let requests = futures::stream::iter([Ok("first".to_string())]).chain(
            futures::stream::repeat_with(|| Err(io::Error::other("bad datagram").into())),
        );
        // Unlike a channel, this holds responses in a buffer until flushed.
        let responses = FramedWrite::new(server, LinesCodec::new());
        let connection = FramedConnection::new(
            tower::service_fn(echo_or_fail),
            Joined::new(requests, responses),
            true,
        )
        .skip_read_errors();
        let server = tokio::spawn(connection);

        assert_eq!(read_response(&mut BufReader::new(client)).await, "first");
        server.abort();
    }

    #[tokio::test]
    async fn service_error_keeps_multiplexed_connection_open() {
        let (output, result) = serve("first\nfail\nthird\n", true, true).await;

        assert_eq!(output, "first\nthird\n");
        assert!(result.is_ok());
    }

    /// How long to wait for a response which should be available immediately.
    const TIMEOUT: Duration = Duration::from_secs(1);

    /// Echoes each request line, except:
    /// - `hang` never completes.
    /// - `wait` completes once `release` is notified.
    #[derive(Clone, Default)]
    struct TestService {
        release: Arc<Notify>,
    }

    impl tower::Service<String> for TestService {
        type Response = String;
        type Error = LinesCodecError;
        type Future = BoxFuture<'static, Result<String, LinesCodecError>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: String) -> Self::Future {
            let release = self.release.clone();
            Box::pin(async move {
                match request.as_str() {
                    "hang" => std::future::pending().await,
                    "wait" => release.notified().await,
                    _ => {}
                }
                Ok(request)
            })
        }
    }

    /// Serve a connection in the background, returning the client side of it.
    fn spawn_server(service: TestService, multiplex: bool) -> BufReader<DuplexStream> {
        let (client, server) = tokio::io::duplex(1024);
        let connection =
            FramedProtocol::new(LinesCodec::new(), multiplex).serve_connection(server, service);
        tokio::spawn(connection);
        BufReader::new(client)
    }

    async fn read_response(client: &mut BufReader<DuplexStream>) -> String {
        let mut line = String::new();
        tokio::time::timeout(TIMEOUT, client.read_line(&mut line))
            .await
            .expect("response was not flushed while another request was pending")
            .expect("read response");
        line.trim_end().to_owned()
    }

    #[tokio::test]
    async fn multiplexed_response_is_flushed_while_earlier_request_is_pending() {
        let mut client = spawn_server(TestService::default(), true);

        client.write_all(b"hang\nfast\n").await.unwrap();

        assert_eq!(read_response(&mut client).await, "fast");
    }

    #[tokio::test]
    async fn pipelined_response_is_flushed_while_later_request_is_pending() {
        let mut client = spawn_server(TestService::default(), false);

        client.write_all(b"fast\nhang\n").await.unwrap();

        assert_eq!(read_response(&mut client).await, "fast");
    }

    #[tokio::test]
    async fn response_completed_later_is_flushed_while_another_request_is_pending() {
        let service = TestService::default();
        let release = service.release.clone();
        let mut client = spawn_server(service, true);

        client.write_all(b"hang\nwait\n").await.unwrap();
        // Let the connection read both requests and go idle before completing one.
        tokio::time::sleep(Duration::from_millis(50)).await;
        release.notify_one();

        assert_eq!(read_response(&mut client).await, "wait");
    }

    #[tokio::test]
    async fn response_is_flushed_after_read_closes_while_another_request_is_pending() {
        let mut client = spawn_server(TestService::default(), true);

        client.write_all(b"hang\nfast\n").await.unwrap();
        // Close the client's write half, so the server stops reading requests.
        client.shutdown().await.unwrap();

        assert_eq!(read_response(&mut client).await, "fast");
    }
}
