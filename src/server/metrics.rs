//! Wrappers which record metrics for a server's connections.
//!
//! See [`Server::with_metrics`] for how to use them, and [`crate::metrics`] for the
//! metrics they record.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Instant;

use pin_project::pin_project;

use super::{Accept, Connection, Protocol, Server};
use crate::metrics::{
    GaugeGuard, SERVER_ACCEPTS, SERVER_CONNECTION_SECONDS, SERVER_OPEN_CONNECTIONS,
};

impl<A, P, S, R, E> Server<A, P, S, R, E>
where
    A: Accept,
{
    /// Record metrics for this server's connections, with `name` as their `server` label.
    ///
    /// Call this after setting the acceptor and the protocol. It wraps both of them, so
    /// it changes their types. The metrics are listed in [`crate::metrics`], in the
    /// constants whose names start with `SERVER_`.
    ///
    /// Use a fixed name, not one built from an address which can change, because
    /// metrics are kept for every name ever used. Servers which share a name are added
    /// together.
    pub fn with_metrics(
        self,
        name: impl Into<Arc<str>>,
    ) -> Server<MeteredAcceptor<A>, MeteredProtocol<P>, S, R, E> {
        let name = name.into();
        Server {
            acceptor: MeteredAcceptor::new(self.acceptor, name.clone()),
            protocol: MeteredProtocol::new(self.protocol, name),
            make_service: self.make_service,
            executor: self.executor,
            accept_policy: self.accept_policy,
            request: self.request,
        }
    }
}

/// An acceptor which counts the connections it accepts, and its errors.
#[derive(Debug, Clone)]
#[pin_project]
pub struct MeteredAcceptor<A> {
    #[pin]
    inner: A,
    name: Arc<str>,
}

impl<A> MeteredAcceptor<A> {
    /// Wrap an acceptor, with `name` as the `server` label.
    pub fn new(inner: A, name: impl Into<Arc<str>>) -> Self {
        Self {
            inner,
            name: name.into(),
        }
    }
}

impl<A> Accept for MeteredAcceptor<A>
where
    A: Accept,
{
    type Connection = A::Connection;
    type Error = A::Error;

    fn poll_accept(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::Connection, Self::Error>> {
        let this = self.project();
        let accepted = ready!(this.inner.poll_accept(cx));
        let result = if accepted.is_ok() { "ok" } else { "error" };
        ::metrics::counter!(SERVER_ACCEPTS, "server" => this.name.clone(), "result" => result)
            .increment(1);
        Poll::Ready(accepted)
    }
}

/// A protocol which measures the connections it serves.
#[derive(Debug, Clone)]
pub struct MeteredProtocol<P> {
    inner: P,
    name: Arc<str>,
}

impl<P> MeteredProtocol<P> {
    /// Wrap a protocol, with `name` as the `server` label.
    pub fn new(inner: P, name: impl Into<Arc<str>>) -> Self {
        Self {
            inner,
            name: name.into(),
        }
    }
}

impl<P, S, IO, R> Protocol<S, IO, R> for MeteredProtocol<P>
where
    P: Protocol<S, IO, R>,
{
    type Response = P::Response;
    type Error = P::Error;
    type Connection = MeteredConnection<P::Connection>;

    fn serve_connection(&self, stream: IO, service: S) -> Self::Connection {
        MeteredConnection {
            inner: self.inner.serve_connection(stream, service),
            open: Some(OpenConnection::new(self.name.clone())),
        }
    }
}

/// A connection which records how long it was open for, and how it ended.
#[derive(Debug)]
#[pin_project]
pub struct MeteredConnection<C> {
    #[pin]
    inner: C,
    /// `None` once the connection has finished. This is after `inner` so that a
    /// connection which is dropped is closed before it stops being counted.
    open: Option<OpenConnection>,
}

impl<C, E> Future for MeteredConnection<C>
where
    C: Future<Output = Result<(), E>>,
{
    type Output = Result<(), E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let result = ready!(this.inner.poll(cx));
        if let Some(mut open) = this.open.take() {
            open.outcome = if result.is_ok() { "ok" } else { "error" };
        }
        Poll::Ready(result)
    }
}

impl<C> Connection for MeteredConnection<C>
where
    C: Connection,
{
    fn graceful_shutdown(self: Pin<&mut Self>) {
        self.project().inner.graceful_shutdown();
    }
}

/// Counts a connection as open until dropped, then records its duration.
#[derive(Debug)]
struct OpenConnection {
    name: Arc<str>,
    started: Instant,
    outcome: &'static str,
    _guard: GaugeGuard,
}

impl OpenConnection {
    fn new(name: Arc<str>) -> Self {
        let gauge = ::metrics::gauge!(SERVER_OPEN_CONNECTIONS, "server" => name.clone());
        Self {
            name,
            started: Instant::now(),
            outcome: "cancelled",
            _guard: GaugeGuard::new(gauge),
        }
    }
}

impl Drop for OpenConnection {
    fn drop(&mut self) {
        ::metrics::histogram!(
            SERVER_CONNECTION_SECONDS,
            "server" => self.name.clone(),
            "outcome" => self.outcome
        )
        .record(self.started.elapsed().as_secs_f64());
    }
}
