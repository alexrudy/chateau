//! Components to build up servers
//!
//! The [`Server`] is the primary entry point - it builds up a tower-based
//! server from a few components.
//!
//! ## Accepting Connections
//!
//! The [`Accept`] trait defines how to listen for and accept connections
//! to the server. For a TCP server, this is a TCP listener which produces
//! TCP connections. Notably, the [`Accept`] trait does not contain the logic
//! to spawn individual connections, and instead passes connections serially
//! through the server. Spawning simultaneous connections is handled farther
//! down the stack by the executor.
//!
//! Connections produced by [`Accept`] should be roughly "dumb" - they should be
//! pipes through which the server can push bytes, and not aware of the request
//! and reply format handled by the server at a higher level - e.g. [`Accept`]
//! doesn't know how to speak HTTP.
//!
//! ## Communication Protocol
//!
//! The [`Protocol`] is the part that transforms requests and responses into bytes
//! that are sent over the transport.
//!
//! ## A "Make-Service" to handle requests
//!
//! Tower has the concept of a "Make Service" – a [`tower::Service`] that returns other
//! [`tower::Service`]'s. Each request is then handled by a single [`tower::Service`]
//! returned from the "Make Service".
//!
//! The simplest "Make Service" just clones a service for each request. See
//! [`SharedService`][crate::services::SharedService].
//!
//! More complicated "Make Services" might limit service / request processing concurrency
//! or provide timeouts. Check out [tower] for more meta-services.
//!
//! ## The Executor
//!
//! This is the component for spawning each connection onto a runtime and monitoring that
//! task, ensuring it gets driven to completion.

use std::marker::PhantomData;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use std::{fmt, io};

use tokio::time::Sleep;
use tracing::Instrument;
use tracing::debug;
use tracing::instrument::Instrumented;

use crate::BoxError;
use crate::{notify, services::MakeServiceRef};

pub use self::accept_policy::{AcceptAction, AcceptPolicy, DefaultAcceptPolicy};
pub use self::builder::{NeedsAcceptor, NeedsExecutor, NeedsProtocol, NeedsService};
pub use self::conn::drivers::{ConnectionDriver, ServerExecutor};
pub use self::conn::drivers::{GracefulConnectionDriver, GracefulServerExecutor};
#[cfg(feature = "metrics")]
pub use self::metrics::{MeteredAcceptor, MeteredConnection, MeteredProtocol};

/// Trait for accepting new connections from raw streams.
pub use self::conn::Accept;
/// Trait for managing and driving a connection.
pub use self::conn::Connection;
/// Trait to convert IO streams into [`Connection`]s
pub use self::conn::Protocol;

mod accept_policy;
mod builder;
#[cfg(feature = "codec")]
pub mod codec;
pub mod conn;
#[cfg(feature = "metrics")]
mod metrics;

/// A server that can accept connections, and run each connection
/// using a [tower::Service].
///
/// To use the server, call `.await` on it. This will start the server
/// and serve until the future is cancelled or the acceptor encounters an
/// error. To cancel the server, drop the future.
///
/// The server also supports graceful shutdown. Provide a future which will
/// resolve when the server should shut down to [`Server::with_graceful_shutdown`]
/// to enable this behavior. In graceful shutdown mode, individual connections
/// will have an opportunity to finish processing before the server stops. The
/// acceptor is dropped as soon as the signal resolves, so that new clients are
/// refused while the open connections finish.
///
/// The generic parameters can be a bit tricky. They are as follows:
///
/// - `A` is the type that can accept connections. This must implement [`Accept`].
/// - `P` is the protocol to use for serving connections. This must implement [`Protocol`].
/// - `S` is the "make service" which generates a service to handle each connection.
///   This must implement [`MakeServiceRef`], and will be passed a reference to the
///   connection stream (to facilitate connection information).
/// - `R` is the request type for the service.
/// - `E` is the executor to use for running the server. This is used to spawn the
///   connection futures.
pub struct Server<A, P, S, R, E> {
    acceptor: A,
    protocol: P,
    make_service: S,
    executor: E,
    accept_policy: AssertUnwindSafe<Box<dyn AcceptPolicy>>,
    request: PhantomData<fn(R) -> ()>,
}

impl<A, P, S, R, E> fmt::Debug for Server<A, P, S, R, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Server").finish()
    }
}

impl Server<(), (), (), (), ()> {
    /// Create a new server builder.
    pub fn builder<R>() -> Server<NeedsAcceptor, NeedsProtocol, NeedsService, R, NeedsExecutor> {
        Server {
            acceptor: Default::default(),
            protocol: Default::default(),
            make_service: Default::default(),
            executor: Default::default(),
            accept_policy: AssertUnwindSafe(Box::new(DefaultAcceptPolicy::default())),
            request: Default::default(),
        }
    }
}

impl<A, P, S, R, E> Server<A, P, S, R, E> {
    /// Create a new server with the given [`tower::make::MakeService`] and [`Accept`], and [`Protocol`].
    pub fn new(acceptor: A, protocol: P, make_service: S, executor: E) -> Self {
        Self {
            acceptor,
            protocol,
            make_service,
            executor,
            accept_policy: AssertUnwindSafe(Box::new(DefaultAcceptPolicy::default())),
            request: PhantomData,
        }
    }

    /// Set the policy for handling errors from the acceptor.
    ///
    /// The default policy skips connections the peer abandoned, backs off when the
    /// process runs out of file descriptors or memory, and fails on anything else.
    /// See [`DefaultAcceptPolicy`] for details.
    ///
    /// Backoff delays use tokio timers, so the server must be polled inside a tokio runtime
    /// when the policy can return [`AcceptAction::Backoff`].
    pub fn with_accept_policy<Policy>(mut self, policy: Policy) -> Self
    where
        Policy: AcceptPolicy + 'static,
    {
        self.accept_policy = AssertUnwindSafe(Box::new(policy));
        self
    }

    /// Shutdown the server gracefully when the given future resolves.
    ///
    /// Graceful shutdown will request that individual connections shut down,
    /// and then block until all connections have been dropped. Some protocols
    /// do not support any sort of graceful shutdown, in which case the connection
    /// will end up polled to completion and closed before the server stops.
    ///
    /// The `signal` is a future that will be polled - when the future resolves,
    /// the graceful shutdown will be triggered.
    ///
    /// This method changes the server type to `GracefulShutdown`, which implements
    /// the [Future] trait but does not include any of the other builder methods - therefore,
    /// it must be called after all of the other builder methods have been called to configure
    /// the server.
    ///
    /// To serve connections without gracefull shutdowns, simply await [Server], it implmenets
    /// [IntoFuture] when fully configured.
    pub fn with_graceful_shutdown<F>(self, signal: F) -> GracefulShutdown<A, P, S, R, E, F>
    where
        S: MakeServiceRef<A::Connection, R>,
        P: Protocol<S::Service, A::Connection, R>,
        A: Accept + Unpin,
        F: Future<Output = ()> + Send + 'static,
        E: ServerExecutor<P, S, A, R>,
    {
        GracefulShutdown::new(self, signal)
    }
}

impl<A, P, S, R, E> IntoFuture for Server<A, P, S, R, E>
where
    S: MakeServiceRef<A::Connection, R>,
    P: Protocol<S::Service, A::Connection, R>,
    A: Accept + Unpin,
    E: ServerExecutor<P, S, A, R>,
{
    type IntoFuture = Serving<A, P, S, R, E>;
    type Output = Result<(), ServerError>;

    fn into_future(self) -> Self::IntoFuture {
        Serving {
            server: Server {
                acceptor: Some(self.acceptor),
                protocol: self.protocol,
                make_service: self.make_service,
                executor: self.executor,
                accept_policy: self.accept_policy,
                request: self.request,
            },
            state: State::Preparing,
            span: tracing::debug_span!("accept"),
        }
    }
}

/// A future that drives the server to accept connections.
#[derive(Debug)]
#[pin_project::pin_project]
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Serving<A, P, S, R, E>
where
    S: MakeServiceRef<A::Connection, R>,
    A: Accept,
{
    /// The acceptor is `None` once the server has stopped accepting connections.
    server: Server<Option<A>, P, S, R, E>,

    span: tracing::Span,

    #[pin]
    state: State<A::Connection, S::Future>,
}

#[derive(Debug)]
#[pin_project::pin_project(project = StateProj, project_replace = StateProjOwn)]
enum State<S, F> {
    Preparing,
    Accepting,
    /// Waiting after an accept error, before accepting again.
    Backoff {
        #[pin]
        sleep: Sleep,
    },
    Making {
        #[pin]
        future: F,
        stream: S,
    },
}

impl<A, P, S, R, E> Serving<A, P, S, R, E>
where
    S: MakeServiceRef<A::Connection, R>,
    P: Protocol<S::Service, A::Connection, R>,
    A: Accept + Unpin,
{
    /// Polls the server to accept a single new connection.
    ///
    /// The returned connection should be spawned on the runtime.
    #[allow(clippy::type_complexity)]
    fn poll_once(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Instrumented<P::Connection>>, ServerError>> {
        let mut me = self.as_mut().project();

        match me.state.as_mut().project() {
            StateProj::Preparing | StateProj::Accepting | StateProj::Backoff { .. }
                if me.server.acceptor.is_none() =>
            {
                return Poll::Pending;
            }
            StateProj::Preparing => {
                ready!(
                    me.span
                        .in_scope(|| me.server.make_service.poll_ready_ref(cx))
                )
                .map_err(ServerError::ready)?;
                me.state.set(State::Accepting);
            }
            StateProj::Backoff { sleep } => {
                ready!(me.span.in_scope(|| sleep.poll(cx)));
                me.state.set(State::Accepting);
            }
            StateProj::Accepting => match ready!(me.span.in_scope(|| {
                match me.server.acceptor.as_mut() {
                    Some(acceptor) => Pin::new(acceptor).poll_accept(cx),
                    None => Poll::Pending,
                }
            })) {
                Ok(stream) => {
                    me.server.accept_policy.on_success();
                    let future = me.server.make_service.make_service_ref(&stream);
                    me.state.set(State::Making { future, stream });
                }
                Err(e) => {
                    let error: BoxError = e.into();
                    let action = match error.downcast_ref::<io::Error>() {
                        Some(io_error) => me.server.accept_policy.on_error(io_error),
                        None => AcceptAction::Fail,
                    };
                    match action {
                        AcceptAction::Continue => {}
                        AcceptAction::Backoff(delay) => {
                            debug!("accept error, backing off for {delay:?}: {error}");
                            me.state.set(State::Backoff {
                                sleep: tokio::time::sleep(delay),
                            });
                        }
                        AcceptAction::Fail => {
                            return Poll::Ready(Err(ServerError::accept(error)));
                        }
                    }
                    return Poll::Ready(Ok(None));
                }
            },
            StateProj::Making { future, .. } => {
                let service =
                    ready!(me.span.in_scope(|| future.poll(cx))).map_err(ServerError::make)?;
                if let StateProjOwn::Making { stream, .. } =
                    me.state.project_replace(State::Preparing)
                {
                    let span = tracing::debug_span!(parent: None, "connection");
                    span.follows_from(me.span.id());

                    let conn = me
                        .server
                        .protocol
                        .serve_connection(stream, service)
                        .instrument(span);

                    return Poll::Ready(Ok(Some(conn)));
                } else {
                    unreachable!("state must still be accepting");
                }
            }
        };
        Poll::Ready(Ok(None))
    }
}

impl<A, P, S, R, E> Future for Serving<A, P, S, R, E>
where
    S: MakeServiceRef<A::Connection, R>,
    P: Protocol<S::Service, A::Connection, R>,
    A: Accept + Unpin,
    E: ServerExecutor<P, S, A, R>,
{
    type Output = Result<(), ServerError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        loop {
            match self.as_mut().poll_once(cx) {
                Poll::Ready(Ok(Some(conn))) => {
                    self.as_mut()
                        .project()
                        .server
                        .executor
                        .execute(ConnectionDriver::new(conn));
                }
                Poll::Ready(Ok(None)) => {}
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[pin_project::pin_project(project=GracefulTimeoutProj)]
enum GracefulTimeout {
    None,
    Inactive(Duration),
    Active(#[pin] tokio::time::Sleep),
    Expired,
}

enum Timeout {
    NotStarted,
    Elapsed,
}

impl GracefulTimeout {
    fn start(mut self: Pin<&mut Self>) {
        let duration = if let GracefulTimeoutProj::Inactive(duration) = self.as_mut().project() {
            *duration
        } else {
            return;
        };

        self.set(GracefulTimeout::Active(tokio::time::sleep(duration)));
    }

    fn is_expired(&self) -> bool {
        matches!(self, GracefulTimeout::Expired)
    }

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Timeout> {
        match self.project() {
            GracefulTimeoutProj::None => Poll::Ready(Timeout::NotStarted),
            GracefulTimeoutProj::Inactive(_) => Poll::Ready(Timeout::NotStarted),
            GracefulTimeoutProj::Active(sleep) => sleep.poll(cx).map(|_| Timeout::Elapsed),
            // Elapsed is only reported once.
            GracefulTimeoutProj::Expired => Poll::Pending,
        }
    }
}

/// A server that can accept connections, and run each connection, and can
/// also process graceful shutdown signals.
///
/// See [`Server::with_graceful_shutdown`] for more details.
#[pin_project::pin_project]
pub struct GracefulShutdown<A, P, S, B, E, F>
where
    S: MakeServiceRef<A::Connection, B>,
    A: Accept,
{
    #[pin]
    server: Serving<A, P, S, B, E>,

    #[pin]
    signal: F,

    #[pin]
    timeout: GracefulTimeout,

    channel: notify::Receiver,
    shutdown: notify::Sender,

    canceller: notify::Canceller,
    cancellation: notify::Cancellation,

    #[pin]
    finished: notify::Notified,
    connection: notify::Sender,
}

impl<A, P, S, R, E, F> GracefulShutdown<A, P, S, R, E, F>
where
    S: MakeServiceRef<A::Connection, R>,
    P: Protocol<S::Service, A::Connection, R>,
    A: Accept + Unpin,
    F: Future<Output = ()>,
    E: ServerExecutor<P, S, A, R>,
{
    fn new(server: Server<A, P, S, R, E>, signal: F) -> Self {
        let (tx, rx) = notify::channel();
        let (tx2, rx2) = notify::channel();
        let (canceller, cancellation) = notify::cancellation();
        Self {
            server: server.into_future(),
            signal,
            channel: rx,
            shutdown: tx,
            canceller,
            cancellation,
            finished: rx2.into_future(),
            connection: tx2,
            timeout: GracefulTimeout::None,
        }
    }

    /// Sets the timeout for the graceful shutdown.
    ///
    /// The timer starts when the shutdown signal resolves. If connections are
    /// still open when it expires, they are cancelled, and once they have all
    /// been dropped the server resolves to [`ServerError::ShutdownTimeout`].
    ///
    /// Cancelling drops the connection future. It does not stop tasks which the
    /// protocol or service spawned separately.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = GracefulTimeout::Inactive(timeout);
        self
    }
}

impl<A, P, S, B, E, F> fmt::Debug for GracefulShutdown<A, P, S, B, E, F>
where
    S: MakeServiceRef<A::Connection, B>,
    A: Accept,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GracefulShutdown").finish()
    }
}

impl<A, P, S, Body, E, F> Future for GracefulShutdown<A, P, S, Body, E, F>
where
    S: MakeServiceRef<A::Connection, Body>,
    P: Protocol<S::Service, A::Connection, Body>,
    A: Accept + Unpin,
    F: Future<Output = ()>,
    E: GracefulServerExecutor<P, S, A, Body>,
{
    type Output = Result<(), ServerError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();

        // This loop means that we will greedily accept available connections
        // from `poll_once` until it returns `Poll::Pending` or Ok(None).
        loop {
            // Check the shutdown signal before accepting a connection. The signal
            // must not be polled again once it has resolved.
            if this.server.server.acceptor.is_some() && this.signal.as_mut().poll(cx).is_ready() {
                debug!("received shutdown signal");
                // tells connections to start shutting down
                this.shutdown.send();

                // start the shutdown timer
                this.timeout.as_mut().start();

                // stops accepting new connections, and closes the listener
                drop(this.server.as_mut().project().server.acceptor.take());
            }

            // Close our copy of the connection sender once no more connections
            // can be spawned.
            let server = this.server.as_ref().get_ref();
            if server.server.acceptor.is_none() && !matches!(server.state, State::Making { .. }) {
                this.connection.send();
            }

            // If all connections have been closed, we definitely don't want to poll
            // for a new connection, so we check this first.
            match this.finished.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    debug!("all connections closed");
                    return Poll::Ready(if this.timeout.is_expired() {
                        Err(ServerError::ShutdownTimeout)
                    } else {
                        Ok(())
                    });
                }
                Poll::Pending => {}
            }

            // If the shutdown timer has expired, cancel whatever is left, then
            // go around again to wait for it to be dropped.
            if matches!(
                this.timeout.as_mut().poll(cx),
                Poll::Ready(Timeout::Elapsed)
            ) {
                debug!("shutdown timer expired");
                this.timeout.set(GracefulTimeout::Expired);
                this.canceller.cancel();
                // abandon any connection still waiting for its service
                this.server.as_mut().project().state.set(State::Preparing);
                continue;
            }

            match this.server.as_mut().poll_once(cx) {
                Poll::Ready(Ok(Some(conn))) => {
                    let shutdown_rx = this.channel.clone();
                    let cancellation = this.cancellation.clone();
                    let finished_tx = this.connection.clone();

                    let span = conn.span().clone();

                    this.server
                        .server
                        .executor
                        .execute(GracefulConnectionDriver::new(
                            conn,
                            shutdown_rx,
                            cancellation,
                            finished_tx,
                            span,
                        ));
                }
                Poll::Ready(Ok(None)) => {}
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// An error that can occur when serving connections.
///
/// This error is only returned at the end of the server. Individual connection's
/// errors are discarded and not returned. To handle an individual connection's
/// error, apply a middleware which can process that error in the Service.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ServerError {
    /// Accept Error
    #[error("accept error: {0}")]
    Accept(#[source] BoxError),

    /// IO Errors
    #[error(transparent)]
    Io(#[from] io::Error),

    /// Errors from the MakeService part of the server.
    #[error("make service: {0}")]
    MakeService(#[source] BoxError),

    /// The graceful shutdown timeout expired before all connections closed.
    #[error("graceful shutdown timed out")]
    ShutdownTimeout,
}

impl ServerError {
    fn accept<A>(error: A) -> Self
    where
        A: Into<BoxError>,
    {
        let boxed = error.into();
        debug!("accept error: {}", boxed);
        Self::Accept(boxed)
    }
}

impl ServerError {
    fn make<E>(error: E) -> Self
    where
        E: Into<BoxError>,
    {
        let boxed = error.into();
        debug!("make service error: {}", boxed);
        Self::MakeService(boxed)
    }

    fn ready<E>(error: E) -> Self
    where
        E: Into<BoxError>,
    {
        let boxed = error.into();
        debug!("ready error: {}", boxed);
        Self::MakeService(boxed)
    }
}
