//! Wrap a transport with TLS

use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use rustls::ClientConfig as TlsClientConfig;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use super::{TlsConnectionError, Transport};
use crate::client::conn::stream::tls::TlsStream;
use crate::client::{TlsConfigError, try_default_tls_config};
use crate::info::HasConnectionInfo;

/// Wrapper around a transport which adds TLS encryption when connecting
/// to a static hostname.
#[derive(Debug, Clone)]
pub struct StaticHostTlsTransport<T> {
    transport: T,
    config: Arc<TlsClientConfig>,
    host: Box<str>,
}

impl<T> StaticHostTlsTransport<T> {
    /// Create a new `TlsTransport`
    pub fn new(transport: T, config: Arc<TlsClientConfig>, host: impl Into<Box<str>>) -> Self {
        Self {
            transport,
            config,
            host: host.into(),
        }
    }

    /// Returns the inner transport and the TLS configuration.
    pub fn into_parts(self) -> (T, Arc<TlsClientConfig>) {
        (self.transport, self.config)
    }

    /// Returns a reference to the inner transport.
    pub fn transport(&self) -> &T {
        &self.transport
    }

    /// Returns a mutable reference to the inner transport.
    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }

    /// Returns a reference to the TLS configuration.
    pub fn config(&self) -> &Arc<TlsClientConfig> {
        &self.config
    }

    /// Target hostnmae used for TLS connections on this transport
    pub fn host(&self) -> &str {
        &self.host
    }
}

impl<T, R> tower::Service<&R> for StaticHostTlsTransport<T>
where
    T: Transport<R>,
    <T as Transport<R>>::IO: HasConnectionInfo + AsyncRead + AsyncWrite + Unpin,
    <<T as Transport<R>>::IO as HasConnectionInfo>::Addr: Clone + Send + Unpin,
{
    type Response = TlsStream<T::IO>;
    type Error = TlsConnectionError<T::Error>;
    type Future = future::TlsConnectionFuture<T, R>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.transport
            .poll_ready(cx)
            .map_err(TlsConnectionError::Connection)
    }

    fn call(&mut self, req: &R) -> Self::Future {
        let config = LazyConfig::ready(self.config.clone());
        let host = self.host.clone();
        let future = self.transport.connect(req);

        future::TlsConnectionFuture::new(future, config, host.into())
    }
}

/// Request wrapper for TLS information
///
/// Allows other services to re-use the infrastructure here
/// by providing a TlsRequest wrapped around their custom request type.
#[derive(Debug, Clone)]
pub struct TlsRequest<R> {
    request: R,
    domain: Option<String>,
}

impl<R> TlsRequest<R> {
    /// Build a new request
    pub fn new(request: R, domain: Option<String>) -> Self {
        Self { request, domain }
    }

    /// Returns true if the request should be sent over TLS.
    pub fn use_tls(&self) -> bool {
        self.domain.is_some()
    }

    /// Returns the domain name for TLS negotiation.
    pub fn domain(&self) -> Option<&str> {
        self.domain.as_deref()
    }

    /// Reference the inner request
    pub fn request(&self) -> &R {
        &self.request
    }

    /// Consumes self, and returns the request.
    pub fn into_request(self) -> R {
        self.request
    }

    /// Consumes self and returns the request and the TLS domain
    pub fn into_parts(self) -> (R, Option<String>) {
        (self.request, self.domain)
    }

    /// Build a new request without a TLS domain name.
    pub fn without_tls(request: R) -> Self {
        Self {
            request,
            domain: None,
        }
    }
}

/// A TLS configuration which is either provided up front, or built from the
/// default when first needed.
#[derive(Debug, Clone)]
struct LazyConfig(Arc<OnceLock<Arc<TlsClientConfig>>>);

impl LazyConfig {
    fn ready(config: Arc<TlsClientConfig>) -> Self {
        Self(Arc::new(OnceLock::from(config)))
    }

    fn deferred() -> Self {
        Self(Arc::new(OnceLock::new()))
    }

    fn get(&self) -> Option<&Arc<TlsClientConfig>> {
        self.0.get()
    }

    /// Get the configuration, building it on this thread if necessary.
    fn load(&self) -> Result<&Arc<TlsClientConfig>, TlsConfigError> {
        if let Some(config) = self.0.get() {
            return Ok(config);
        }

        let config = Arc::new(try_default_tls_config()?);
        Ok(self.0.get_or_init(|| config))
    }

    /// Build the configuration on tokio's blocking pool.
    fn spawn_load(
        &self,
        runtime: &Handle,
    ) -> JoinHandle<Result<Arc<TlsClientConfig>, TlsConfigError>> {
        let this = self.clone();
        runtime.spawn_blocking(move || this.load().cloned())
    }
}

/// Transport via TLS
#[derive(Debug, Clone)]
pub struct TlsTransport<T> {
    transport: T,
    config: LazyConfig,
}

impl<T> TlsTransport<T> {
    /// Create a new `TlsTransport`
    pub fn new(transport: T, config: Arc<TlsClientConfig>) -> Self {
        Self {
            transport,
            config: LazyConfig::ready(config),
        }
    }

    /// Create a new `TlsTransport` using the default TLS configuration.
    ///
    /// The configuration is not built here. It is built when a TLS connection is
    /// first made, on tokio's blocking pool, then reused by this transport and
    /// its clones. Reading it first with [`TlsTransport::config`] builds it on
    /// the calling thread instead. A failure to build it is returned from the
    /// connection attempt as [`TlsConnectionError::Config`], and the next attempt
    /// tries again.
    pub fn with_default_config(transport: T) -> Self {
        Self {
            transport,
            config: LazyConfig::deferred(),
        }
    }

    /// Returns the inner transport and the TLS configuration.
    ///
    /// # Panics
    ///
    /// See [`TlsTransport::config`].
    pub fn into_parts(self) -> (T, Arc<TlsClientConfig>) {
        let config = self.config().clone();
        (self.transport, config)
    }

    /// Returns the inner transport, without building a TLS configuration.
    pub fn into_transport(self) -> T {
        self.transport
    }

    /// Returns a reference to the inner transport.
    pub fn transport(&self) -> &T {
        &self.transport
    }

    /// Returns a mutable reference to the inner transport.
    pub fn transport_mut(&mut self) -> &mut T {
        &mut self.transport
    }

    /// Returns a reference to the TLS configuration, building the default
    /// configuration if it has not been built yet.
    ///
    /// # Panics
    ///
    /// Panics if the transport was created with [`TlsTransport::with_default_config`]
    /// and the default configuration can't be built.
    pub fn config(&self) -> &Arc<TlsClientConfig> {
        self.config.load().unwrap_or_else(|error| panic!("{error}"))
    }
}

impl<T, R> tower::Service<TlsRequest<&R>> for TlsTransport<T>
where
    T: Transport<R>,
    <T as Transport<R>>::IO: HasConnectionInfo + AsyncRead + AsyncWrite + Unpin,
    <<T as Transport<R>>::IO as HasConnectionInfo>::Addr: Clone + Send + Unpin,
{
    type Response = TlsStream<T::IO>;
    type Error = TlsConnectionError<T::Error>;
    type Future = future::TlsConnectionFuture<T, R>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.transport
            .poll_ready(cx)
            .map_err(TlsConnectionError::Connection)
    }

    fn call(&mut self, req: TlsRequest<&R>) -> Self::Future {
        let (req, Some(host)) = req.into_parts() else {
            return future::TlsConnectionFuture::error(TlsConnectionError::NoDomain);
        };

        let config = self.config.clone();
        let future = self.transport.connect(req);

        future::TlsConnectionFuture::new(future, config, host)
    }
}

pub mod future {
    //! TLS Connection Futures

    use std::fmt;
    use std::future::Future;
    use std::sync::Arc;
    use std::task::{Context, Poll, ready};

    use pin_project::pin_project;
    use tokio::io::{AsyncRead, AsyncWrite};

    use crate::stream::tls::TlsHandshakeStream as _;

    use super::super::Transport;
    use super::*;

    #[pin_project(project = StateProject, project_replace = StateProjectOwned)]
    enum State<T, A>
    where
        T: Transport<A>,
    {
        Connecting {
            #[pin]
            future: T::Future,
            config: LazyConfig,
            domain: String,
        },

        LoadingConfig {
            load: JoinHandle<Result<Arc<TlsClientConfig>, TlsConfigError>>,
            // Taken when the load completes.
            stream: Option<T::IO>,
            domain: String,
        },

        Handshake {
            stream: TlsStream<T::IO>,
        },

        Error {
            error: TlsConnectionError<<T as Transport<A>>::Error>,
        },

        Invalid,
    }

    impl<T, A> fmt::Debug for State<T, A>
    where
        T: Transport<A>,
    {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                State::Connecting { .. } => f.debug_struct("Connecting").finish(),
                State::LoadingConfig { .. } => f.debug_struct("LoadingConfig").finish(),
                State::Handshake { .. } => f.debug_struct("Handshake").finish(),
                State::Error { .. } => f.debug_struct("Error").finish(),
                State::Invalid => f.debug_struct("Invalid").finish(),
            }
        }
    }

    /// Future returned from `TlsTransport` which produces transport.
    #[pin_project]
    #[derive(Debug)]
    pub struct TlsConnectionFuture<T, A>
    where
        T: Transport<A>,
    {
        #[pin]
        state: State<T, A>,
        span: Option<tracing::Span>,
    }

    impl<T, A> TlsConnectionFuture<T, A>
    where
        T: Transport<A>,
    {
        pub(super) fn new(future: T::Future, config: LazyConfig, domain: String) -> Self {
            Self {
                state: State::Connecting {
                    future,
                    config,
                    domain,
                },
                span: None,
            }
        }

        /// Create a future which is effectively `Ready(Err(error))` to short-circuit.
        pub fn error(error: TlsConnectionError<T::Error>) -> Self {
            Self {
                state: State::Error { error },
                span: None,
            }
        }
    }

    impl<T, A> Future for TlsConnectionFuture<T, A>
    where
        T: Transport<A>,
        <T as Transport<A>>::IO: HasConnectionInfo + AsyncRead + AsyncWrite + Unpin,
        <<T as Transport<A>>::IO as HasConnectionInfo>::Addr: Clone + Send + Unpin,
    {
        type Output = Result<TlsStream<T::IO>, TlsConnectionError<T::Error>>;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let mut this = self.project();
            loop {
                match this.state.as_mut().project() {
                    StateProject::Connecting {
                        future,
                        config,
                        domain,
                    } => match future.poll(cx) {
                        Poll::Ready(Ok(stream)) => {
                            let _guard = this
                                .span
                                .get_or_insert_with(|| tracing::trace_span!("tls"))
                                .enter();
                            tracing::trace!("Transport connected");
                            let domain = std::mem::take(domain);

                            // Without a tokio runtime there is no blocking pool,
                            // so the configuration is built right here.
                            let next = match (config.get(), Handle::try_current()) {
                                (None, Ok(runtime)) => State::LoadingConfig {
                                    load: config.spawn_load(&runtime),
                                    stream: Some(stream),
                                    domain,
                                },
                                _ => match config.load() {
                                    Ok(config) => {
                                        match TlsStream::try_new(stream, &domain, config.clone()) {
                                            Ok(stream) => State::Handshake { stream },
                                            Err(e) => State::Error {
                                                error: TlsConnectionError::InvalidDomain(e.0),
                                            },
                                        }
                                    }
                                    Err(error) => State::Error {
                                        error: TlsConnectionError::Config(error),
                                    },
                                },
                            };
                            this.state.set(next);
                        }
                        Poll::Ready(Err(e)) => {
                            tracing::trace!(?e, "Transport connection error");
                            this.span.take();
                            return Poll::Ready(Err(TlsConnectionError::Connection(e)));
                        }
                        Poll::Pending => return Poll::Pending,
                    },
                    StateProject::LoadingConfig {
                        load,
                        stream,
                        domain,
                    } => {
                        let config = match ready!(Pin::new(load).poll(cx)) {
                            Ok(result) => result,
                            Err(error) if error.is_panic() => {
                                std::panic::resume_unwind(error.into_panic())
                            }
                            Err(_) => Err(TlsConfigError::Cancelled),
                        };

                        let next = match config {
                            Ok(config) => {
                                let stream =
                                    stream.take().expect("stream is present while loading");

                                match TlsStream::try_new(stream, &domain, config.clone()) {
                                    Ok(stream) => State::Handshake { stream },
                                    Err(e) => State::Error {
                                        error: TlsConnectionError::InvalidDomain(e.0),
                                    },
                                }
                            }
                            Err(error) => State::Error {
                                error: TlsConnectionError::Config(error),
                            },
                        };
                        this.state.set(next);
                    }
                    StateProject::Handshake { stream } => {
                        let _guard = this
                            .span
                            .get_or_insert_with(|| tracing::trace_span!("tls"))
                            .enter();
                        match stream.poll_handshake(cx) {
                            Poll::Ready(Ok(())) => {
                                let StateProjectOwned::Handshake { stream } =
                                    this.state.project_replace(State::Invalid)
                                else {
                                    unreachable!();
                                };

                                tracing::trace!("TLS handshake complete");
                                drop(_guard);
                                this.span.take();

                                return Poll::Ready(Ok(stream));
                            }
                            Poll::Ready(Err(e)) => {
                                tracing::trace!(?e, "Transport handshake error");
                                drop(_guard);
                                this.span.take();
                                return Poll::Ready(Err(TlsConnectionError::Handshake(e)));
                            }
                            Poll::Pending => return Poll::Pending,
                        }
                    }
                    StateProject::Error { .. } => {
                        let StateProjectOwned::Error { error } =
                            this.state.project_replace(State::Invalid)
                        else {
                            unreachable!();
                        };
                        this.span.take();
                        return Poll::Ready(Err(error));
                    }
                    StateProject::Invalid => panic!("polled after ready"),
                };
            }
        }
    }
}

#[cfg(all(test, feature = "duplex"))]
mod test {
    use super::*;
    use crate::client::conn::transport::duplex::DuplexTransport;
    use crate::stream::duplex::DuplexClient;

    #[test]
    fn default_config_is_built_on_first_use() {
        let (client, _incoming): (DuplexClient, _) = crate::stream::duplex::pair();
        let transport = TlsTransport::with_default_config(DuplexTransport::new(1024, client));
        let clone = transport.clone();
        assert!(transport.config.get().is_none());

        #[cfg(any(feature = "tls-ring", feature = "tls-aws-lc"))]
        {
            let config = transport.config().clone();
            assert!(Arc::ptr_eq(&config, clone.config()));
        }

        let _ = clone.into_transport();
    }

    /// Connect with the default config to a server which immediately hangs up.
    #[cfg(any(feature = "tls-ring", feature = "tls-aws-lc"))]
    async fn connect_loads_config() {
        use futures::StreamExt as _;
        use tower::Service as _;

        let (client, mut incoming) = crate::stream::duplex::pair();
        let mut transport = TlsTransport::with_default_config(DuplexTransport::new(1024, client));

        let connect = transport.call(TlsRequest::new(&(), Some("example.com".into())));
        let (result, ()) = tokio::join!(connect, async {
            drop(incoming.next().await);
        });

        assert!(matches!(result, Err(TlsConnectionError::Handshake(_))));
        assert!(transport.config.get().is_some());
    }

    #[cfg(any(feature = "tls-ring", feature = "tls-aws-lc"))]
    #[test]
    fn config_loads_on_any_runtime() {
        for mut builder in [
            tokio::runtime::Builder::new_current_thread(),
            tokio::runtime::Builder::new_multi_thread(),
        ] {
            let runtime = builder.enable_all().build().unwrap();
            runtime.block_on(connect_loads_config());
            runtime.block_on(tokio::task::LocalSet::new().run_until(connect_loads_config()));
        }
    }

    /// Connect `transport` to a server which accepts and immediately hangs up.
    #[cfg(any(feature = "tls-ring", feature = "tls-aws-lc"))]
    async fn connect_and_hang_up<S, R>(
        transport: &mut S,
        request: R,
        incoming: &mut crate::stream::duplex::DuplexIncoming,
    ) -> Result<S::Response, S::Error>
    where
        S: tower::Service<R>,
    {
        use futures::StreamExt as _;

        let connect = transport.call(request);
        let (result, ()) = tokio::join!(connect, async {
            drop(incoming.next().await);
        });
        result
    }

    #[cfg(any(feature = "tls-ring", feature = "tls-aws-lc"))]
    #[tokio::test]
    async fn invalid_domain_is_an_error() {
        let (client, mut incoming) = crate::stream::duplex::pair();
        let config = Arc::new(try_default_tls_config().unwrap());
        let mut transport = TlsTransport::new(DuplexTransport::new(1024, client), config);

        let request = TlsRequest::new(&(), Some("not a hostname".into()));
        let result = connect_and_hang_up(&mut transport, request, &mut incoming).await;

        assert!(
            matches!(&result, Err(TlsConnectionError::InvalidDomain(d)) if d == "not a hostname"),
            "unexpected result: {result:?}"
        );
    }

    /// The first connection with a default config takes a separate path, which
    /// waits for the config to load before creating the TLS stream.
    #[cfg(any(feature = "tls-ring", feature = "tls-aws-lc"))]
    #[tokio::test]
    async fn invalid_domain_is_an_error_while_loading_default_config() {
        let (client, mut incoming) = crate::stream::duplex::pair();
        let mut transport = TlsTransport::with_default_config(DuplexTransport::new(1024, client));
        assert!(transport.config.get().is_none());

        let request = TlsRequest::new(&(), Some("not a hostname".into()));
        let result = connect_and_hang_up(&mut transport, request, &mut incoming).await;

        assert!(
            matches!(&result, Err(TlsConnectionError::InvalidDomain(d)) if d == "not a hostname"),
            "unexpected result: {result:?}"
        );
    }

    #[cfg(any(feature = "tls-ring", feature = "tls-aws-lc"))]
    #[tokio::test]
    async fn invalid_static_host_is_an_error() {
        let (client, mut incoming) = crate::stream::duplex::pair();
        let config = Arc::new(try_default_tls_config().unwrap());
        let mut transport = StaticHostTlsTransport::new(
            DuplexTransport::new(1024, client),
            config,
            "not a hostname",
        );

        let result = connect_and_hang_up(&mut transport, &(), &mut incoming).await;

        assert!(
            matches!(&result, Err(TlsConnectionError::InvalidDomain(d)) if d == "not a hostname"),
            "unexpected result: {result:?}"
        );
    }
}
