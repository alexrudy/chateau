//! Connectors couple a transport with a protocol to create a connection.
//!
//! In a high-level client, the connector is integrated with the connection pool, to facilitate
//! connection re-use and pre-emption. The connector here is instead meant to be used without
//! a connection pool, when it is known that a new connection should be created every time
//! that the service gets called.
//!
//! This can be useful if you are developing or testing a transport or protocol implementation.
//! Creating a `Connector` object and awaiting it will give you a connection to the server,
//! which will obey the `Connection` trait.

use std::fmt;
use std::future::Future;
use std::future::IntoFuture;
use std::pin::Pin;

use std::task::Context;
use std::task::Poll;
use std::task::ready;

use pin_project::pin_project;
use thiserror::Error;

use crate::client::conn::ConnectionError;
use crate::client::conn::Protocol;
use crate::client::conn::Transport;
use crate::info::ConnectionInfo;
use crate::info::HasConnectionInfo;

use crate::client::conn::connection::Connection;

pub(in crate::client) struct ConnectorMeta {
    overall_span: tracing::Span,

    transport_span: Option<tracing::Span>,
    protocol_span: Option<tracing::Span>,
}

impl ConnectorMeta {
    pub(in crate::client) fn new() -> Self {
        let overall_span = tracing::Span::current();

        Self {
            overall_span,
            transport_span: None,
            protocol_span: None,
        }
    }

    #[allow(dead_code)]
    pub(in crate::client) fn current(&self) -> &tracing::Span {
        &self.overall_span
    }

    pub(in crate::client) fn transport(&mut self) -> &tracing::Span {
        self.transport_span
            .get_or_insert_with(|| tracing::trace_span!(parent: &self.overall_span, "transport"))
    }

    pub(in crate::client) fn protocol(&mut self) -> &tracing::Span {
        self.protocol_span
            .get_or_insert_with(|| tracing::trace_span!(parent: &self.overall_span, "protocol"))
    }
}

/// Error that can occur during the connection process.
#[derive(Debug, Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error<Transport, Protocol> {
    /// Error occurred during the connection
    #[error("creating connection")]
    Connecting(#[source] Transport),

    /// Error occurred during the handshake
    #[error("handshaking connection")]
    Handshaking(#[source] Protocol),

    /// Connection can't even be attempted
    #[error("connection closed")]
    Unavailable,
}

/// The phases of establishing a connection.
///
/// The transport and the protocol become ready independently: the transport
/// starts connecting as soon as it is ready, while the protocol may still be
/// waiting in `poll_ready`. The protocol only has to be ready by the time
/// the connected stream is handed to it. `Protocol::poll_ready` does not depend
/// on a connected stream, so it is polled in every phase before the handshake.
#[pin_project(project = PhaseProjected, project_replace = PhaseOwned)]
#[allow(clippy::large_enum_variant)]
enum Phase<T, P, R>
where
    T: Transport<R>,
    P: Protocol<<T as Transport<R>>::IO, R>,
{
    /// Waiting for the transport to be ready to connect.
    PollReady,

    /// Connecting the transport.
    Connect {
        #[pin]
        future: T::Future,
    },

    /// The transport connected before the protocol was ready; holding the
    /// stream until the protocol can accept it.
    Staged { stream: T::IO },

    /// Handshaking the protocol over the connected stream.
    Handshake {
        #[pin]
        future: <P as Protocol<T::IO, R>>::Future,
        info: ConnectionInfo<<<T as Transport<R>>::IO as HasConnectionInfo>::Addr>,
    },
}

impl<T, P, R> fmt::Debug for Phase<T, P, R>
where
    T: Transport<R>,
    P: Protocol<T::IO, R>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Phase::PollReady => f.debug_tuple("PollReady").finish(),
            Phase::Connect { .. } => f.debug_tuple("Connect").finish(),
            Phase::Staged { .. } => f.debug_tuple("Staged").finish(),
            Phase::Handshake { .. } => f.debug_tuple("Handshake").finish(),
        }
    }
}

/// A connector combines the futures required to connect to a transport
/// and then complete the protocol's associated startup handshake.
#[pin_project]
pub struct Connector<T, P, R>
where
    T: Transport<R>,
    P: Protocol<<T as Transport<R>>::IO, R>,
{
    #[pin]
    phase: Phase<T, P, R>,
    transport: T,
    protocol: P,
    protocol_ready: bool,
    request: Option<R>,
    multiplex: bool,
}

impl<T, P, R> fmt::Debug for Connector<T, P, R>
where
    T: Transport<R>,
    P: Protocol<T::IO, R>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connector")
            .field("state", &self.phase)
            .field("protocol_ready", &self.protocol_ready)
            .finish_non_exhaustive()
    }
}

impl<T, P, R> Connector<T, P, R>
where
    T: Transport<R>,
    P: Protocol<T::IO, R>,
{
    /// Create a new connection from a transport connector and a protocol.
    pub fn new(transport: T, protocol: P, request: R) -> Self {
        Self {
            multiplex: protocol.multiplex(),
            phase: Phase::PollReady,
            transport,
            protocol,
            protocol_ready: false,
            request: Some(request),
        }
    }

    /// Whether the underlying protocol supports multiplexing.
    pub fn multiplex(&self) -> bool {
        self.multiplex
    }

    /// Unwrap the connector returning just the inner request while it is pinned
    #[track_caller]
    pub(crate) fn take_request_pinned(mut self: Pin<&mut Self>) -> R {
        self.as_mut()
            .project()
            .request
            .take()
            .expect("Request unavailalbe after polling")
    }

    /// Consume a connector which has not yet been polled, returning just
    /// the request it was created with.
    #[track_caller]
    pub(crate) fn into_request(self) -> R {
        self.request.expect("Request unavailable after polling")
    }

    /// True if this attempt can be driven to completion: either it still
    /// holds the request, or it has already passed the point of needing it.
    pub(crate) fn can_complete(&self) -> bool {
        self.request.is_some() || !matches!(self.phase, Phase::PollReady)
    }

    /// Take the request, if it hasn't already been taken.
    pub(crate) fn take_request_if_present(self: Pin<&mut Self>) -> Option<R> {
        self.project().request.take()
    }
}

#[allow(type_alias_bounds)]
type ConnectorError<T, P, R>
where
    T: Transport<R>,
    P: Protocol<T::IO, R>,
= Error<<T as Transport<R>>::Error, <P as Protocol<T::IO, R>>::Error>;

impl<T, P, R> Connector<T, P, R>
where
    T: Transport<R>,
    P: Protocol<T::IO, R>,
{
    #[allow(clippy::type_complexity)]
    pub(in crate::client) fn poll_connector<F>(
        mut self: Pin<&mut Self>,
        notify: F,
        meta: &mut ConnectorMeta,
        cx: &mut Context<'_>,
    ) -> Poll<Result<P::Connection, ConnectorError<T, P, R>>>
    where
        F: FnOnce(bool),
    {
        let mut this = self.as_mut().project();
        let mut notifier = Some(notify);

        loop {
            // The protocol is polled on every pass until it reports ready, even
            // while the transport is still connecting, so that its waker is
            // registered and a failure surfaces promptly.
            if !matches!(this.phase.as_ref().get_ref(), Phase::Handshake { .. })
                && !*this.protocol_ready
            {
                let _entered = meta.protocol().enter();
                match <P as Protocol<T::IO, R>>::poll_ready(this.protocol, cx) {
                    Poll::Ready(Ok(())) => *this.protocol_ready = true,
                    Poll::Ready(Err(error)) => {
                        return Poll::Ready(Err(Error::Handshaking(error)));
                    }
                    Poll::Pending => {}
                }
            }

            match this.phase.as_mut().project() {
                PhaseProjected::PollReady => {
                    {
                        let _entered = meta.transport().enter();
                        if let Err(error) = ready!(this.transport.poll_ready(cx)) {
                            return Poll::Ready(Err(Error::Connecting(error)));
                        }
                    }

                    let Some(request) = this.request.as_ref() else {
                        // The request was taken before we could connect.
                        return Poll::Ready(Err(Error::Unavailable));
                    };

                    let _entered = meta.transport().enter();
                    let future = this.transport.connect(request);

                    tracing::trace!("transport ready");
                    this.phase.set(Phase::Connect { future });
                }

                PhaseProjected::Connect { future } => {
                    let _entered = meta.transport().enter();
                    let stream = match ready!(future.poll(cx)) {
                        Ok(stream) => stream,
                        Err(error) => return Poll::Ready(Err(Error::Connecting(error))),
                    };

                    tracing::trace!("transport connected");

                    if *this.protocol_ready {
                        let (multiplex, next) = Self::begin_handshake(this.protocol, stream);
                        if let Some(notifier) = notifier.take() {
                            notifier(multiplex);
                        }
                        this.phase.set(next);
                    } else {
                        tracing::trace!("waiting for protocol before handshake");
                        this.phase.set(Phase::Staged { stream });
                    }
                }

                PhaseProjected::Staged { .. } => {
                    if !*this.protocol_ready {
                        return Poll::Pending;
                    }

                    // Take the stream out of the state, leaving a placeholder
                    // which is immediately overwritten below.
                    let PhaseOwned::Staged { stream } =
                        this.phase.as_mut().project_replace(Phase::PollReady)
                    else {
                        unreachable!("matched `Staged` above");
                    };

                    let (multiplex, next) = Self::begin_handshake(this.protocol, stream);
                    if let Some(notifier) = notifier.take() {
                        notifier(multiplex);
                    }
                    this.phase.set(next);
                }

                PhaseProjected::Handshake { future, .. } => {
                    let _entered = meta.protocol().enter();

                    return future.poll(cx).map(|result| match result {
                        Ok(conn) => {
                            tracing::debug!("connection ready");
                            Ok(conn)
                        }
                        Err(error) => Err(Error::Handshaking(error)),
                    });
                }
            }
        }
    }

    /// Hand a connected stream to a ready protocol, starting the handshake.
    ///
    /// Returns whether the protocol will multiplex on this connection, and the
    /// next phase.
    fn begin_handshake(protocol: &mut P, stream: T::IO) -> (bool, Phase<T, P, R>) {
        let info = stream.info();

        // Ask the protocol whether it will multiplex on this specific
        // connection now that the transport has produced a connected
        // stream (and, e.g., completed any TLS/ALPN negotiation). This
        // can differ from the eager, pre-connect answer cached in
        // `self.multiplex`.
        let multiplex = protocol.multiplex_ready(&stream);
        let future = protocol.connect(stream);

        tracing::trace!(multiplex, "handshake ready");

        (multiplex, Phase::Handshake { future, info })
    }
}

/// A future that resolves to a connection.
#[pin_project]
pub struct ConnectorFuture<T, P, R>
where
    T: Transport<R>,
    P: Protocol<T::IO, R>,
{
    #[pin]
    connector: Connector<T, P, R>,
    meta: ConnectorMeta,
}

impl<T, P, R> fmt::Debug for ConnectorFuture<T, P, R>
where
    T: Transport<R>,
    P: Protocol<T::IO, R>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ConnectorFuture")
            .field(&self.connector)
            .finish()
    }
}

impl<T, P, R> Future for ConnectorFuture<T, P, R>
where
    T: Transport<R>,
    P: Protocol<T::IO, R>,
{
    type Output = Result<(P::Connection, R), ConnectorError<T, P, R>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.as_mut().project();

        let connection = ready!(
            this.connector
                .as_mut()
                .poll_connector(|_| (), this.meta, cx)
        );
        Poll::Ready(connection.map(|c| {
            (
                c,
                this.connector
                    .project()
                    .request
                    .take()
                    .expect("connector polled in invalid state (request)"),
            )
        }))
    }
}

impl<T, P, R> IntoFuture for Connector<T, P, R>
where
    T: Transport<R>,
    P: Protocol<T::IO, R>,
{
    type Output = Result<(P::Connection, R), ConnectorError<T, P, R>>;
    type IntoFuture = ConnectorFuture<T, P, R>;

    fn into_future(self) -> Self::IntoFuture {
        let meta = ConnectorMeta::new();

        ConnectorFuture {
            connector: self,
            meta,
        }
    }
}

/// A layer which provides a connection for a request.
///
/// No pooling is done.
#[derive(Debug, Clone)]
pub struct ConnectorLayer<T, P> {
    transport: T,
    protocol: P,
}

impl<T, P> ConnectorLayer<T, P> {
    /// Create a new `ConnectorLayer` wrapping the given transport and protocol.
    pub fn new(transport: T, protocol: P) -> Self {
        Self {
            transport,
            protocol,
        }
    }
}

impl<S, T, P> tower::layer::Layer<S> for ConnectorLayer<T, P>
where
    T: Clone,
    P: Clone,
{
    type Service = ConnectorService<S, T, P>;

    fn layer(&self, inner: S) -> Self::Service {
        ConnectorService::new(inner, self.transport.clone(), self.protocol.clone())
    }
}

/// A service that opens a connection with a given transport and protocol.
#[derive(Debug, Clone)]
pub struct ConnectorService<S, T, P> {
    inner: S,
    transport: T,
    protocol: P,
}

impl<S, T, P> ConnectorService<S, T, P> {
    /// Create a new `ConnectorService` wrapping the given service, transport, and protocol.
    pub fn new(inner: S, transport: T, protocol: P) -> Self {
        Self {
            inner,
            transport,
            protocol,
        }
    }
}

impl<S, T, P, Req> tower::Service<Req> for ConnectorService<S, T, P>
where
    P: Protocol<T::IO, Req> + Clone + Send + Sync + 'static,
    P::Connection: Connection<Req>,
    T: Transport<Req> + Clone + Send + 'static,
    T::IO: Unpin,
    S: tower::Service<
            (P::Connection, Req),
            Response = <<P as Protocol<<T as Transport<Req>>::IO, Req>>::Connection as Connection<Req>>::Response,
        > + Clone
        + Send
        + 'static,
    S::Error: Send + 'static,
{
    type Response = S::Response;
    type Error = ConnectionError< T::Error, <P as Protocol<T::IO, Req>>::Error, S::Error>;
    type Future = self::future::ResponseFuture< T, P, P::Connection, S, Req, S::Response>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.transport
            .poll_ready(cx)
            .map_err(ConnectionError::Connecting)
    }

    fn call(&mut self, req: Req) -> Self::Future {
        let connector =
            Connector::new(self.transport.clone(), self.protocol.clone(), req);

        self::future::ResponseFuture::new(connector, self.inner.clone())
    }
}

mod future {
    use super::{Connector, ConnectorMeta};

    use std::fmt;
    use std::future::Future;
    use std::task::Poll;

    use pin_project::pin_project;

    use crate::client::conn::ConnectionError;
    use crate::client::conn::{Connection, Protocol, Transport};

    /// A future that resolves to an HTTP response.
    #[pin_project]
    pub struct ResponseFuture<T, P, C, S, Req, Res>
    where
        T: Transport<Req> + Send + 'static,
        P: Protocol<T::IO, Req, Connection = C> + Send + 'static,
        C: Connection<Req>,
        S: tower::Service<(C, Req), Response = Res> + Send + 'static,
    {
        #[pin]
        inner: ResponseFutureState<T, P, C, S, Req, Res>,
        meta: ConnectorMeta,

        _body: std::marker::PhantomData<fn(Req) -> Res>,
    }

    impl<T, P, C, S, Req, Res> fmt::Debug for ResponseFuture<T, P, C, S, Req, Res>
    where
        T: Transport<Req> + Send + 'static,
        P: Protocol<T::IO, Req, Connection = C> + Send + 'static,
        C: Connection<Req>,
        S: tower::Service<(C, Req), Response = Res> + Send + 'static,
    {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("ResponseFuture").finish()
        }
    }

    impl<T, P, C, S, Req, Res> ResponseFuture<T, P, C, S, Req, Res>
    where
        T: Transport<Req> + Send + 'static,
        P: Protocol<T::IO, Req, Connection = C> + Send + 'static,
        C: Connection<Req>,
        S: tower::Service<(C, Req), Response = Res> + Send + 'static,
    {
        pub(super) fn new(connector: Connector<T, P, Req>, service: S) -> Self {
            Self {
                inner: ResponseFutureState::Connect { connector, service },
                meta: ConnectorMeta::new(),
                _body: std::marker::PhantomData,
            }
        }

        #[allow(dead_code, clippy::type_complexity)]
        fn error(
            error: ConnectionError<
                T::Error,
                <P as Protocol<<T as Transport<Req>>::IO, Req>>::Error,
                S::Error,
            >,
        ) -> Self {
            Self {
                inner: ResponseFutureState::ConnectionError(Some(error)),
                meta: ConnectorMeta::new(),
                _body: std::marker::PhantomData,
            }
        }
    }

    impl<T, P, C, S, Req, Res> Future for ResponseFuture<T, P, C, S, Req, Res>
    where
        T: Transport<Req> + Send + 'static,
        P: Protocol<T::IO, Req, Connection = C> + Send + 'static,
        C: Connection<Req>,
        S: tower::Service<(C, Req), Response = Res> + Send + 'static,
    {
        type Output = Result<
            Res,
            ConnectionError<
                T::Error,
                <P as Protocol<<T as Transport<Req>>::IO, Req>>::Error,
                S::Error,
            >,
        >;

        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> Poll<Self::Output> {
            loop {
                let mut this = self.as_mut().project();
                let next = match this.inner.as_mut().project() {
                    ResponseFutureStateProj::Connect {
                        mut connector,
                        service,
                    } => match connector.as_mut().poll_connector(|_| (), this.meta, cx) {
                        Poll::Ready(Ok(conn)) => ResponseFutureState::Request(
                            service.call((
                                conn,
                                connector
                                    .project()
                                    .request
                                    .take()
                                    .expect("request polled again"),
                            )),
                        ),
                        Poll::Ready(Err(error)) => {
                            return Poll::Ready(Err(error.into()));
                        }
                        Poll::Pending => {
                            return Poll::Pending;
                        }
                    },
                    ResponseFutureStateProj::Request(fut) => match fut.poll(cx) {
                        Poll::Ready(Ok(response)) => {
                            return Poll::Ready(Ok(response));
                        }
                        Poll::Ready(Err(error)) => {
                            return Poll::Ready(Err(ConnectionError::Service(error)));
                        }
                        Poll::Pending => {
                            return Poll::Pending;
                        }
                    },
                    ResponseFutureStateProj::ConnectionError(error) => {
                        return Poll::Ready(Err(error.take().expect("error polled after return")));
                    }
                };
                this.inner.set(next);
            }
        }
    }

    #[pin_project(project=ResponseFutureStateProj)]
    #[allow(clippy::large_enum_variant)]
    enum ResponseFutureState<T, P, C, S, Req, Res>
    where
        T: Transport<Req> + Send + 'static,
        P: Protocol<T::IO, Req, Connection = C> + Send + 'static,
        C: Connection<Req>,
        S: tower::Service<(C, Req), Response = Res> + Send + 'static,
    {
        Connect {
            #[pin]
            connector: Connector<T, P, Req>,
            service: S,
        },
        ConnectionError(
            #[allow(clippy::type_complexity)]
            Option<
                ConnectionError<
                    T::Error,
                    <P as Protocol<<T as Transport<Req>>::IO, Req>>::Error,
                    S::Error,
                >,
            >,
        ),
        Request(#[pin] S::Future),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use static_assertions::assert_impl_all;

    assert_impl_all!(ConnectorMeta: Send, Sync);
    assert_impl_all!(Error< std::io::Error, std::io::Error>: std::error::Error, Send, Sync);

    #[test]
    fn test_error_variants() {
        use std::convert::Infallible;

        let connecting_error: Error<String, Infallible> = Error::Connecting("test".to_string());
        assert_eq!(format!("{connecting_error}"), "creating connection");

        let handshaking_error: Error<Infallible, String> = Error::Handshaking("test".to_string());
        assert_eq!(format!("{handshaking_error}"), "handshaking connection");

        let unavailable_error: Error<Infallible, Infallible> = Error::Unavailable;
        assert_eq!(format!("{unavailable_error}"), "connection closed");
    }

    #[cfg(feature = "mock")]
    mod mock_tests {
        use super::*;
        use crate::client::conn::protocol::mock::{MockProtocol, MockRequest};
        use crate::client::conn::transport::mock::MockTransport;

        #[test]
        fn test_connector_new() {
            let transport = MockTransport::single();
            let protocol = MockProtocol::default();
            let request = MockRequest;

            let connector = Connector::new(transport, protocol, request);

            assert!(!connector.multiplex);
            assert!(connector.request.is_some());
        }

        #[test]
        fn test_poll_connector_multiplex_ready_overrides_eager_multiplex() {
            use std::cell::Cell;

            // The eager, pre-connect answer says "don't block others" (multiplex
            // = false), but the protocol decides -- once it has a connected
            // stream -- that it can in fact multiplex (e.g. because ALPN
            // negotiated something shareable).
            let transport = MockTransport::reusable();
            let protocol = MockProtocol::new(false).with_multiplex_ready(true);
            let request = MockRequest;

            let connector = Connector::new(transport, protocol, request);
            assert!(
                !connector.multiplex(),
                "eager multiplex answer should be false"
            );

            let mut connector = std::pin::pin!(connector);
            let mut meta = ConnectorMeta::new();
            let notified = Cell::new(false);

            let waker = std::task::Waker::noop();
            let mut cx = Context::from_waker(waker);

            let result =
                connector
                    .as_mut()
                    .poll_connector(|val| notified.set(val), &mut meta, &mut cx);

            let Poll::Ready(connection) = result else {
                panic!("connector should resolve immediately for the mock transport/protocol");
            };
            assert!(connection.is_ok());
            assert!(
                notified.get(),
                "notifier should fire based on multiplex_ready, not the eager multiplex() answer"
            );
        }

        #[test]
        fn test_poll_connector_multiplex_ready_can_suppress_eager_multiplex() {
            use std::cell::Cell;

            // The eager answer optimistically says "block others" (multiplex =
            // true), but once connected, the protocol decides it cannot
            // actually multiplex this particular stream.
            let transport = MockTransport::reusable();
            let protocol = MockProtocol::new(true).with_multiplex_ready(false);
            let request = MockRequest;

            let connector = Connector::new(transport, protocol, request);
            assert!(
                connector.multiplex(),
                "eager multiplex answer should be true"
            );

            let mut connector = std::pin::pin!(connector);
            let mut meta = ConnectorMeta::new();
            let notified = Cell::new(false);

            let waker = std::task::Waker::noop();
            let mut cx = Context::from_waker(waker);

            let result =
                connector
                    .as_mut()
                    .poll_connector(|val| notified.set(val), &mut meta, &mut cx);

            let Poll::Ready(connection) = result else {
                panic!("connector should resolve immediately for the mock transport/protocol");
            };
            assert!(connection.is_ok());
            assert!(
                !notified.get(),
                "notifier should not fire when multiplex_ready overrides the eager answer to false"
            );
        }

        #[test]
        fn test_poll_connector_transport_poll_ready_error() {
            // The transport fails while polling for readiness, before a
            // connection attempt is ever made. The notifier must never fire,
            // since we never even reach the handshake stage.
            use std::cell::Cell;

            let transport = MockTransport::poll_ready_error();
            let protocol = MockProtocol::default();
            let request = MockRequest;

            let mut connector = std::pin::pin!(Connector::new(transport, protocol, request));
            let mut meta = ConnectorMeta::new();
            let notified = Cell::new(false);

            let waker = std::task::Waker::noop();
            let mut cx = Context::from_waker(waker);

            let result =
                connector
                    .as_mut()
                    .poll_connector(|val| notified.set(val), &mut meta, &mut cx);

            let Poll::Ready(Err(error)) = result else {
                panic!("connector should resolve immediately with an error");
            };
            assert!(matches!(error, Error::Connecting(_)));
            assert!(
                !notified.get(),
                "notifier should not fire when the transport never becomes ready"
            );
        }

        #[test]
        fn test_poll_connector_transport_connect_error() {
            // The transport's readiness check succeeds, but the connection
            // attempt itself fails. The notifier must never fire, since we
            // never reach the handshake stage.
            use std::cell::Cell;

            let transport = MockTransport::error();
            let protocol = MockProtocol::default();
            let request = MockRequest;

            let mut connector = std::pin::pin!(Connector::new(transport, protocol, request));
            let mut meta = ConnectorMeta::new();
            let notified = Cell::new(false);

            let waker = std::task::Waker::noop();
            let mut cx = Context::from_waker(waker);

            let result =
                connector
                    .as_mut()
                    .poll_connector(|val| notified.set(val), &mut meta, &mut cx);

            let Poll::Ready(Err(error)) = result else {
                panic!("connector should resolve immediately with an error");
            };
            assert!(matches!(error, Error::Connecting(_)));
            assert!(
                !notified.get(),
                "notifier should not fire when the transport fails to connect"
            );
        }

        #[test]
        fn test_poll_connector_handshake_poll_ready_error() {
            // The transport connects fine, but the protocol fails while
            // polling for readiness to perform the handshake. The notifier
            // must never fire, since multiplexing is never decided.
            use std::cell::Cell;

            let transport = MockTransport::reusable();
            let protocol = MockProtocol::new(true).with_ready_error();
            let request = MockRequest;

            let mut connector = std::pin::pin!(Connector::new(transport, protocol, request));
            let mut meta = ConnectorMeta::new();
            let notified = Cell::new(false);

            let waker = std::task::Waker::noop();
            let mut cx = Context::from_waker(waker);

            let result =
                connector
                    .as_mut()
                    .poll_connector(|val| notified.set(val), &mut meta, &mut cx);

            let Poll::Ready(Err(error)) = result else {
                panic!("connector should resolve immediately with an error");
            };
            assert!(matches!(error, Error::Handshaking(_)));
            assert!(
                !notified.get(),
                "notifier should not fire when the protocol never becomes ready"
            );
        }

        #[test]
        fn test_poll_connector_transport_connects_while_protocol_pending() {
            // The transport should connect while the protocol is still waiting
            // in `poll_ready`; the stream is held until the protocol is ready,
            // and only then is the notifier fired and the handshake started.
            use std::cell::Cell;

            let transport = MockTransport::reusable();
            // `poll_connector` re-polls the protocol on each phase transition
            // within a single call, so use enough pending polls to span them.
            let protocol = MockProtocol::new(true).with_ready_pending(4);
            let request = MockRequest;

            let mut connector = Box::pin(Connector::new(transport, protocol, request));
            let mut meta = ConnectorMeta::new();
            let notified = Cell::new(None);

            let waker = std::task::Waker::noop();
            let mut cx = Context::from_waker(waker);

            let result = connector.as_mut().poll_connector(
                |val| notified.set(Some(val)),
                &mut meta,
                &mut cx,
            );
            assert!(result.is_pending(), "protocol is not ready yet");
            assert!(
                format!("{connector:?}").contains("Staged"),
                "transport should already be connected, got {connector:?}"
            );
            assert_eq!(notified.get(), None, "handshake must not have started");

            let result = connector.as_mut().poll_connector(
                |val| notified.set(Some(val)),
                &mut meta,
                &mut cx,
            );
            assert!(result.is_pending(), "protocol still not ready");

            let result = connector.as_mut().poll_connector(
                |val| notified.set(Some(val)),
                &mut meta,
                &mut cx,
            );
            assert!(matches!(result, Poll::Ready(Ok(_))));
            assert_eq!(notified.get(), Some(true));
        }

        #[test]
        fn test_poll_connector_handshake_future_error() {
            // The transport connects and the protocol is ready, but the
            // handshake itself fails. The notifier must fire before the
            // handshake future resolves, since multiplexing is decided as
            // soon as the handshake starts.
            use std::cell::Cell;

            let transport = MockTransport::reusable();
            let protocol = MockProtocol::new(true).with_handshake_error();
            let request = MockRequest;

            let mut connector = std::pin::pin!(Connector::new(transport, protocol, request));
            let mut meta = ConnectorMeta::new();
            let notified = Cell::new(false);

            let waker = std::task::Waker::noop();
            let mut cx = Context::from_waker(waker);

            let result =
                connector
                    .as_mut()
                    .poll_connector(|val| notified.set(val), &mut meta, &mut cx);

            let Poll::Ready(Err(error)) = result else {
                panic!("connector should resolve immediately with an error");
            };
            assert!(matches!(error, Error::Handshaking(_)));
            assert!(
                notified.get(),
                "notifier should fire once the handshake is attempted, even if it fails"
            );
        }

        #[test]
        fn test_connector_debug() {
            let transport = MockTransport::single();
            let protocol = MockProtocol::default();
            let request = MockRequest;

            let connector = Connector::new(transport, protocol, request);
            let debug_str = format!("{connector:?}");

            assert!(debug_str.contains("Connector"));
            assert!(debug_str.contains("state"));
        }

        #[test]
        fn test_connector_layer_new() {
            let transport = MockTransport::single();
            let protocol = MockProtocol::default();

            let layer = ConnectorLayer::new(transport, protocol);

            let debug_str = format!("{layer:?}");
            assert!(debug_str.contains("ConnectorLayer"));
        }

        #[test]
        fn test_connector_service_new() {
            let inner_service = tower::service_fn(
                |_: (crate::client::conn::protocol::mock::MockSender, MockRequest)| async {
                    Ok::<_, std::convert::Infallible>(
                        crate::client::conn::protocol::mock::MockResponse,
                    )
                },
            );
            let transport = MockTransport::single();
            let protocol = MockProtocol::default();

            let service = ConnectorService::new(inner_service, transport, protocol);

            let debug_str = format!("{service:?}");
            assert!(debug_str.contains("ConnectorService"));
        }
    }
}
