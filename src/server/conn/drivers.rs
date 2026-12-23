use std::fmt;
use std::future::{Future, IntoFuture as _};
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use pin_project::pin_project;
use tower::BoxError;
use tracing::Span;
use tracing::debug;
use tracing::instrument::Instrumented;

use crate::BoxFuture;
use crate::notify;
use crate::private::Sealed;
use crate::rt::Executor;
use crate::server::{Accept, Connection, MakeServiceRef, Protocol};

/// The error from a single connection task.
///
/// These errors are logged, and do not stop the server.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConnectionError<E> {
    /// The make service could not create a service for this connection.
    #[error("make service: {0}")]
    MakeService(#[source] BoxError),

    /// The connection failed while being served.
    #[error("connection: {0}")]
    Connection(E),
}

/// A single connection: waits for the make service to produce a service,
/// then serves the stream with it.
///
/// - `F` is the future returned by the make service.
/// - `IO` is the accepted stream.
/// - `P` is the protocol, and `C` is the connection it creates.
/// - `R` is the request type for the service.
#[pin_project]
pub struct Connecting<F, IO, P, C, R> {
    #[pin]
    state: ConnectingState<F, IO, P, C>,
    shutdown: bool,
    request: PhantomData<fn(R)>,
}

#[pin_project(project = ConnectingProj, project_replace = ConnectingOwned)]
enum ConnectingState<F, IO, P, C> {
    Making {
        #[pin]
        future: F,
        stream: IO,
        protocol: Arc<P>,
    },
    Serving {
        #[pin]
        conn: C,
    },
    /// The make service failed, and the stream has been dropped.
    Failed,
}

impl<F, IO, P, C, R> Connecting<F, IO, P, C, R> {
    pub(in crate::server) fn new(future: F, stream: IO, protocol: Arc<P>) -> Self {
        Self {
            state: ConnectingState::Making {
                future,
                stream,
                protocol,
            },
            shutdown: false,
            request: PhantomData,
        }
    }
}

impl<F, IO, P, C, R> fmt::Debug for Connecting<F, IO, P, C, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connecting").finish()
    }
}

impl<F, IO, P, C, R, S, ME> Future for Connecting<F, IO, P, C, R>
where
    F: Future<Output = Result<S, ME>>,
    ME: Into<BoxError>,
    P: Protocol<S, IO, R, Connection = C>,
    C: Connection + Future<Output = Result<(), P::Error>>,
{
    type Output = Result<(), ConnectionError<P::Error>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();

        loop {
            match this.state.as_mut().project() {
                ConnectingProj::Making { future, .. } => {
                    let result = ready!(future.poll(cx));
                    let ConnectingOwned::Making {
                        stream, protocol, ..
                    } = this.state.as_mut().project_replace(ConnectingState::Failed)
                    else {
                        unreachable!("state was just matched");
                    };

                    let service =
                        result.map_err(|error| ConnectionError::MakeService(error.into()))?;
                    this.state.set(ConnectingState::Serving {
                        conn: protocol.serve_connection(stream, service),
                    });

                    // Pass on a shutdown which arrived while the service was being made.
                    if *this.shutdown {
                        if let ConnectingProj::Serving { conn } = this.state.as_mut().project() {
                            conn.graceful_shutdown();
                        }
                    }
                }
                ConnectingProj::Serving { conn } => {
                    return conn.poll(cx).map_err(ConnectionError::Connection);
                }
                ConnectingProj::Failed => panic!("connection polled after completion"),
            }
        }
    }
}

impl<F, IO, P, C, R> Connection for Connecting<F, IO, P, C, R>
where
    C: Connection,
{
    fn graceful_shutdown(self: Pin<&mut Self>) {
        let this = self.project();
        *this.shutdown = true;
        if let ConnectingProj::Serving { conn } = this.state.project() {
            conn.graceful_shutdown();
        }
    }
}

/// The connection future which a server hands to its executor.
pub type ServerConnection<P, S, A, R> = Connecting<
    <S as MakeServiceRef<<A as Accept>::Connection, R>>::Future,
    <A as Accept>::Connection,
    P,
    <P as Protocol<
        <S as MakeServiceRef<<A as Accept>::Connection, R>>::Service,
        <A as Accept>::Connection,
        R,
    >>::Connection,
    R,
>;

/// An executor suitable for spawning connection futures
/// and driving them to completion.
pub trait ServerExecutor<P, S, A, R>:
    Executor<
        ConnectionDriver<
            Instrumented<ServerConnection<P, S, A, R>>,
            ConnectionError<<P as Protocol<S::Service, A::Connection, R>>::Error>,
        >,
    > + Sealed<(P, S, A, R)>
where
    P: Protocol<S::Service, A::Connection, R>,
    S: MakeServiceRef<A::Connection, R>,
    A: Accept,
{
}

impl<P, S, A, R, E> ServerExecutor<P, S, A, R> for E
where
    P: Protocol<S::Service, A::Connection, R>,
    S: MakeServiceRef<A::Connection, R>,
    A: Accept,
    E: Executor<
        ConnectionDriver<
            Instrumented<ServerConnection<P, S, A, R>>,
            ConnectionError<<P as Protocol<S::Service, A::Connection, R>>::Error>,
        >,
    >,
{
}

impl<P, S, A, R, E> Sealed<(P, S, A, R)> for E {}

/// Internal struct to manage driving a connection
/// to completion.
///
/// Only used in the bounds for ServerExecutor.
#[derive(Debug)]
#[pin_project]
pub struct ConnectionDriver<C, E> {
    #[pin]
    conn: C,
    _phantom: PhantomData<fn() -> E>,
}

impl<C, E> ConnectionDriver<C, E> {
    pub(in crate::server) fn new(conn: C) -> Self {
        ConnectionDriver {
            conn,
            _phantom: PhantomData,
        }
    }
}

impl<C, E> Future for ConnectionDriver<C, E>
where
    C: Future<Output = Result<(), E>>,
    E: fmt::Debug,
{
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.conn.poll(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(()),
            Poll::Ready(Err(e)) => {
                debug!("connection error: {:?}", e);
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// An executor suitable for spawning connection futures
/// and driving them to completion.
pub trait GracefulServerExecutor<P, S, A, R>:
    Executor<
        GracefulConnectionDriver<
            Instrumented<ServerConnection<P, S, A, R>>,
            ConnectionError<<P as Protocol<S::Service, A::Connection, R>>::Error>,
        >,
    > + ServerExecutor<P, S, A, R>
    + Sealed<(P, S, A, R, ())>
where
    P: Protocol<S::Service, A::Connection, R>,
    S: MakeServiceRef<A::Connection, R>,
    A: Accept,
{
}

impl<P, S, A, R, E> GracefulServerExecutor<P, S, A, R> for E
where
    P: Protocol<S::Service, A::Connection, R>,
    S: MakeServiceRef<A::Connection, R>,
    A: Accept,
    E: ServerExecutor<P, S, A, R>
        + Executor<
            GracefulConnectionDriver<
                Instrumented<ServerConnection<P, S, A, R>>,
                ConnectionError<<P as Protocol<S::Service, A::Connection, R>>::Error>,
            >,
        > + Sealed<(P, S, A, R, ())>,
{
}

impl<P, S, A, R, E> Sealed<(P, S, A, R, ())> for E
where
    P: Protocol<S::Service, A::Connection, R>,
    S: MakeServiceRef<A::Connection, R>,
    A: Accept,
    E: Executor<
        GracefulConnectionDriver<
            Instrumented<ServerConnection<P, S, A, R>>,
            ConnectionError<<P as Protocol<S::Service, A::Connection, R>>::Error>,
        >,
    >,
{
}

/// Internal struct to manage driving a connection to completion while
/// handling graceful shutdown.
#[pin_project]
pub struct GracefulConnectionDriver<C, E> {
    #[pin]
    conn: ConnectionDriver<C, E>,
    #[pin]
    shutdown: Option<notify::Notified>,
    cancel: BoxFuture<'static, ()>,
    finished: notify::Sender,
    span: Span,
}

impl<C, E> fmt::Debug for GracefulConnectionDriver<C, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GracefulConnectionDriver").finish()
    }
}

impl<C, E> GracefulConnectionDriver<C, E> {
    pub(in crate::server) fn new(
        conn: C,
        shutdown: notify::Receiver,
        cancel: notify::Cancellation,
        finished: notify::Sender,
        span: Span,
    ) -> Self {
        Self {
            conn: ConnectionDriver::new(conn),
            shutdown: Some(shutdown.into_future()),
            cancel: cancel.into_future(),
            finished,
            span,
        }
    }
}

impl<C, E> Future for GracefulConnectionDriver<Instrumented<C>, E>
where
    C: Connection + Future<Output = Result<(), E>>,
    E: fmt::Debug,
{
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();

        let _guard = this.span.enter();

        if this.cancel.as_mut().poll(cx).is_ready() {
            debug!("connection cancelled");
            // `finished` is left for drop, which closes the connection first.
            return Poll::Ready(());
        }

        loop {
            match this.conn.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    this.finished.send();
                    return Poll::Ready(());
                }
                Poll::Pending => {}
            };

            // Once the shutdown signal has been handled, only the connection
            // is left to wait on, and polling it above registered the waker.
            let Some(shutdown) = this.shutdown.as_mut().as_pin_mut() else {
                return Poll::Pending;
            };

            match shutdown.poll(cx) {
                Poll::Ready(()) => {
                    debug!("connection received shutdown signal");
                    this.conn
                        .as_mut()
                        .project()
                        .conn
                        .inner_pin_mut()
                        .graceful_shutdown();
                    // Loop to poll the connection again, so it can act on the shutdown.
                    this.shutdown.set(None);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::task::Waker;

    use tracing::Instrument as _;

    use super::*;

    /// A connection which stays busy until `done` is set, even after
    /// being asked to shut down gracefully.
    #[derive(Debug, Default)]
    struct BusyConnection {
        polls: usize,
        shutdowns: usize,
        done: bool,
    }

    impl Future for BusyConnection {
        type Output = Result<(), Infallible>;

        fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
            self.polls += 1;
            // Fail, rather than hang the test, if the driver spins.
            assert!(self.polls < 10, "driver is busy-looping on the connection");
            if self.done {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }
    }

    impl Connection for BusyConnection {
        fn graceful_shutdown(mut self: Pin<&mut Self>) {
            self.shutdowns += 1;
        }
    }

    #[test]
    fn graceful_shutdown_of_busy_connection_yields() {
        let (mut shutdown_tx, shutdown_rx) = notify::channel();
        let (finished_tx, _finished_rx) = notify::channel();
        let (_canceller, cancellation) = notify::cancellation();
        let mut driver = Box::pin(GracefulConnectionDriver::new(
            BusyConnection::default().instrument(Span::none()),
            shutdown_rx,
            cancellation,
            finished_tx,
            Span::none(),
        ));
        let mut cx = Context::from_waker(Waker::noop());

        assert!(driver.as_mut().poll(&mut cx).is_pending());

        shutdown_tx.send();
        assert!(driver.as_mut().poll(&mut cx).is_pending());
        let conn = driver.conn.conn.inner();
        assert_eq!(conn.shutdowns, 1);
        // The connection is polled again so it can act on the shutdown.
        assert_eq!(conn.polls, 3);

        // Later wakeups poll the connection once, without repeating the shutdown.
        assert!(driver.as_mut().poll(&mut cx).is_pending());
        let conn = driver.conn.conn.inner();
        assert_eq!(conn.shutdowns, 1);
        assert_eq!(conn.polls, 4);

        driver
            .as_mut()
            .project()
            .conn
            .project()
            .conn
            .inner_pin_mut()
            .done = true;
        assert!(driver.as_mut().poll(&mut cx).is_ready());
    }
}
