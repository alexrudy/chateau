//! Connection Pooling for Clients
//!
//! The `pool` module provides a connection pool for clients, which allows for multiple connections to be made to a
//! remote host and reused across multiple requests. This is supported in the `ClientService` type.
//!
//! This connection pool is specifically designed with HTTP connections in mind. It separates the treatment of the
//! connection (e.g. HTTP/1.1, HTTP/2, etc) from the transport (e.g. TCP, TCP+TLS, etc). This allows the pool to be used
//! with any type of connection, as long as it implements the `PoolableConnection` trait, and any type of transport,
//! as long as it implements the `PoolableTransport` trait. This also allows the pool to be used with upgradeable
//! connections, such as HTTP/1.1 connections that can be upgraded to HTTP/2, where the pool will have new HTTP/2
//! connections wait for in-progress upgrades from HTTP/1.1 connections to complete and use those, rather than creating
//! new connections.
//!
//! Pool configuration happens in the `Config` type, which allows for setting the maximum idle duration of a connection,
//! and the maximum number of idle connections per host.

use std::collections::HashMap;
use std::fmt;
use std::ops::Deref;
use std::ops::DerefMut;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;
use tracing::trace;

mod checkout;
mod idle;
mod key;
mod lock;
pub mod manager;
mod metrics;
pub(super) mod service;

use crate::BoxError;

pub(super) use self::checkout::Checkout;
use self::idle::IdleConnections;
pub(super) use self::key::Token;
use self::key::TokenMap;
use self::lock::WeakMutex;
use self::manager::ConnectionManager;
use self::manager::ConnectionManagerConfig;
use self::manager::InnerConnectionManager;

use super::conn::Connection;
use super::conn::Connector;
use super::conn::Protocol;
use super::conn::Transport;

/// Error building a key
#[derive(Debug, thiserror::Error)]
#[error("{inner}")]
pub struct KeyError {
    #[source]
    inner: BoxError,
}

impl KeyError {
    /// Create a new `KeyError` from an error
    pub fn new<E>(err: E) -> Self
    where
        E: Into<BoxError>,
    {
        Self { inner: err.into() }
    }
}

/// Key which links an address and request to a connection.
pub trait Key<R>: Eq + std::hash::Hash + fmt::Debug {
    /// Build a pool key from an address and request
    fn build_key(request: &R) -> Result<Self, KeyError>
    where
        Self: Sized;
}

/// A pool of connections to remote hosts.
///
/// The pool makes use of a `Checkout` to represent a connection that is being checked out of the pool. The `Checkout`
/// type requires a `Connector` to be provided, which provides a future that will create a new connection to the remote
/// host, and a future that will perform the handshake for the connection. The `Checkout` ensures that in-progress
/// connection state is correctly managed, and that duplicate connections are not made unnecessarily.
///
/// The pool also provides a `Pooled` type, which is a wrapper around a connection that will return the connection to
/// the pool when dropped, if the connection is still open and has not been marked as reusable (reusable connections
/// are always kept in the pool - there is no need to return dropped copies).
///
/// The pool forgets a key once it has no open idle connections, no checkouts in progress, and no connections which
/// are due to be returned. It looks for these keys during a checkout for any key, at most once every
/// [`sweep_interval`](ConnectionManagerConfig::sweep_interval), so a pool which is no longer used keeps the keys it has.
#[derive(Debug)]
pub struct Pool<C, R, K>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
    K: Key<R>,
{
    inner: Arc<Mutex<PoolInner<C, R>>>,

    // NOTE: The token map is stored on the Pool, not the PoolInner so that the generic K argument doesn't
    // propogate into the pool inner and reference, only the connection type propogates.
    keys: Arc<Mutex<TokenMap<K>>>,
}

impl<C, R, K> Clone for Pool<C, R, K>
where
    R: Send + 'static,
    C: PoolableConnection<R>,
    K: Key<R>,
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            keys: self.keys.clone(),
        }
    }
}

impl<C, R, K> Pool<C, R, K>
where
    R: Send + 'static,
    C: PoolableConnection<R>,
    K: Key<R>,
{
    pub(crate) fn new(config: ConnectionManagerConfig) -> Self {
        Self {
            inner: Arc::new(Mutex::new(PoolInner::new(config))),
            keys: Arc::new(Mutex::new(TokenMap::default())),
        }
    }
}

impl<C, R, K> Default for Pool<C, R, K>
where
    R: Send + 'static,
    C: PoolableConnection<R>,
    K: Key<R>,
{
    fn default() -> Self {
        Self::new(ConnectionManagerConfig::default())
    }
}

impl<C, R, K> Pool<C, R, K>
where
    R: Send + 'static,
    C: PoolableConnection<R>,
    K: Key<R>,
{
    /// Create a checkout for a connection to the given key (host/port pair).
    ///
    /// The checkout has several potential behaviors:
    ///
    /// 1. A connection already exists in the pool. It will be immediately available when
    /// polling the checkout object.
    /// 2. A connection is pending (probably in the handshake phase). The checkout will wait
    /// for the pending connection to be ready and re-used.
    /// 3. The checkout will create a new connection if none is available.
    /// 4. During the connection phase, if a new connection is returned to the pool, it will be returned
    /// in place of this one. If `continue_after_preemtion` is `true` in the pool config, the in-progress
    /// connection will continue in the background if it has already started, and then be returned to
    /// the pool on completion.
    #[cfg_attr(not(tarpaulin), tracing::instrument(skip_all, fields(?key), level="debug"))]
    pub(crate) fn checkout<T, P>(&self, key: K, connector: Connector<T, P, R>) -> Checkout<T, P, R>
    where
        T: Transport<R> + Send,
        P: Protocol<T::IO, R, Connection = C> + Send + 'static,
        C: PoolableConnection<R>,
    {
        // Hold both locks throughout, so that a sweep can't forget the token before its manager is used.
        let mut keys = self.keys.lock();
        let mut inner = self.inner.lock();

        if inner.sweep_is_due() {
            inner.sweep(&mut keys);
        }

        let token = keys.insert(key);
        let config = inner.config.clone();
        let manager = inner
            .connections
            .entry(token)
            .or_insert_with(|| ConnectionManager::new(config));

        manager.checkout(connector)
    }
}

#[derive(Debug)]
pub(in crate::client) struct PoolInner<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    config: Arc<ConnectionManagerConfig>,
    connections: HashMap<Token, ConnectionManager<C, R>>,
    /// When the pool last looked for unused keys, or was created.
    last_sweep: Instant,
}

impl<C, R> PoolInner<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    fn new(config: ConnectionManagerConfig) -> Self {
        Self {
            config: Arc::new(config),
            connections: HashMap::new(),
            last_sweep: Instant::now(),
        }
    }

    fn sweep_is_due(&self) -> bool {
        self.config
            .sweep_interval
            .is_some_and(|interval| self.last_sweep.elapsed() >= interval)
    }

    /// Forget the keys which are not in use, along with their managers.
    fn sweep<K>(&mut self, keys: &mut TokenMap<K>)
    where
        K: Eq + std::hash::Hash,
    {
        self.last_sweep = Instant::now();
        let before = self.connections.len();
        self.connections.retain(|_, manager| !manager.prune());
        keys.retain(|token| self.connections.contains_key(&token));
        trace!(
            removed = before - self.connections.len(),
            remaining = self.connections.len(),
            "swept unused keys"
        );
    }
}

/// A [`crate::client::conn::Transport`] Stream that can produce connections
/// which might be poolable.
///
/// This trait is used by the pool connection checkout process before
/// the handshake occurs to check if the connection has negotiated or
/// upgraded to a protocol which enables multiplexing. This is an
/// optimistic check, and the connection will be checked again after
/// the handshake is complete.
pub trait PoolableStream: Unpin + Send + Sized + 'static {
    /// Returns `true` if the transport can be re-used, usually
    /// because it has used ALPN to negotiate a protocol that can
    /// be multiplexed.
    ///
    /// This is effectively speculative, so should only return `true`
    /// when we are sure that the connection on this transport
    /// will be able to multiplex.
    fn can_share(&self) -> bool;
}

/// A [`crate::client::conn::Connection`] that can be pooled.
///
/// These connections must report to the pool whether they remain open,
/// and whether they can be shared / multiplexed.
///
/// The pool will call [`PoolableConnection::reuse`] to get a new connection
/// to return to the pool, which will multiplex against this one. If multiplexing
/// is not possible, then `None` should be returned.
pub trait PoolableConnection<R>: Connection<R> + Unpin + Send + Sized + 'static
where
    R: Send + 'static,
{
    /// Returns `true` if the connection is open.
    fn is_open(&self) -> bool;

    /// Returns `true` if the connection can be shared / multiplexed.
    ///
    /// If this returns `true`, then [`PoolableConnection::reuse`] will be called to get
    /// a new connection to return to the pool.
    fn can_share(&self) -> bool;

    /// Returns a new connection to return to the pool, which will multiplex
    /// against this one if possible.
    fn reuse(&mut self) -> Option<Self>;
}

type ManagerRef<C, R> = WeakMutex<InnerConnectionManager<C, R>>;

/// Wrapper type for a connection which is managed by a pool.
///
/// This type is used outside of the Pool to ensure that dropped
/// connections are returned to the pool. The underlying connection
/// is available via `Deref` and `DerefMut`.
pub struct Pooled<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    connection: Option<C>,
    manager: ManagerRef<C, R>,
}

impl<C, R> Pooled<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    fn take(mut self) -> C {
        self.connection
            .take()
            .expect("connection only taken on Drop")
    }
}

impl<C, R> fmt::Debug for Pooled<C, R>
where
    C: fmt::Debug + PoolableConnection<R>,
    R: Send + 'static,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Pooled").field(&self.connection).finish()
    }
}

impl<C, R> Deref for Pooled<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    type Target = C;

    fn deref(&self) -> &Self::Target {
        self.connection
            .as_ref()
            .expect("connection only taken on Drop")
    }
}

impl<C, R> DerefMut for Pooled<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.connection
            .as_mut()
            .expect("connection only taken on Drop")
    }
}

impl<C, R> Connection<R> for Pooled<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    type Response = C::Response;
    type Error = <C as Connection<R>>::Error;
    type Future = C::Future;

    fn send_request(&mut self, request: R) -> Self::Future {
        (**self).send_request(request)
    }

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        <C as Connection<R>>::poll_ready(&mut **self, cx)
    }
}

impl<C, R> PoolableConnection<R> for Pooled<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    fn reuse(&mut self) -> Option<Self> {
        let manager = self.manager.clone();
        (**self).reuse().map(|c| Pooled {
            connection: Some(c),
            manager,
        })
    }

    fn is_open(&self) -> bool {
        (**self).is_open()
    }

    fn can_share(&self) -> bool {
        (**self).can_share()
    }
}

impl<C, R> Drop for Pooled<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            if !connection.can_share() {
                tokio::spawn(WhenReady {
                    connection: Some(connection),
                    pool: self.manager.clone(),
                });
            }
        }
    }
}

/// A future which resolves when the connection is ready again
#[derive(Debug)]
struct WhenReady<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    connection: Option<C>,
    pool: ManagerRef<C, R>,
}

impl<C, R> std::future::Future for WhenReady<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        match self
            .connection
            .as_mut()
            .expect("connection polled after drop")
            .poll_ready(cx)
        {
            std::task::Poll::Ready(Ok(())) => std::task::Poll::Ready(()),
            std::task::Poll::Ready(Err(err)) => {
                tracing::trace!(error = %err, "connection errored while polling for readiness");
                std::task::Poll::Ready(())
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

impl<C, R> Drop for WhenReady<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            if connection.is_open() {
                if let Some(mut pool) = self.pool.lock() {
                    trace!("open connection returned to pool");
                    pool.push(connection, &self.pool);
                }
            }
        }
    }
}

#[cfg(all(test, feature = "mock"))]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::client::conn::protocol::mock::{MockRequest, MockSender};
    use crate::client::conn::transport::mock::MockTransport;

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Host(&'static str);

    impl Key<MockRequest> for Host {
        fn build_key(_: &MockRequest) -> Result<Self, KeyError> {
            Ok(Host("default"))
        }
    }

    type TestPool = Pool<MockSender, MockRequest, Host>;

    fn pool(idle_timeout: Option<Duration>) -> TestPool {
        Pool::new(ConnectionManagerConfig {
            idle_timeout,
            ..Default::default()
        })
    }

    async fn connect(pool: &TestPool, host: &'static str) -> Pooled<MockSender, MockRequest> {
        pool.checkout(Host(host), MockTransport::single().connector(MockRequest))
            .await
            .unwrap()
    }

    /// Let connections which were dropped go back to the pool.
    async fn settle() {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    fn sweep(pool: &TestPool) {
        let mut keys = pool.keys.lock();
        pool.inner.lock().sweep(&mut keys);
    }

    /// The number of keys, which must match the number of managers.
    fn len(pool: &TestPool) -> usize {
        let mut keys = 0;
        pool.keys.lock().retain(|_| {
            keys += 1;
            true
        });
        assert_eq!(keys, pool.inner.lock().connections.len());
        keys
    }

    #[tokio::test]
    async fn sweep_forgets_closed_connections() {
        let pool = pool(None);
        let conn = connect(&pool, "a").await;
        let other = conn.clone();
        drop(conn);
        settle().await;

        sweep(&pool);
        assert_eq!(len(&pool), 1, "an open idle connection is kept");

        other.close();
        sweep(&pool);
        assert_eq!(len(&pool), 0);
    }

    #[tokio::test]
    async fn sweep_forgets_expired_connections() {
        let pool = pool(Some(Duration::from_millis(1)));
        drop(connect(&pool, "a").await);
        settle().await;
        std::thread::sleep(Duration::from_millis(10));

        sweep(&pool);
        assert_eq!(len(&pool), 0);
    }

    #[tokio::test]
    async fn sweep_keeps_checkouts_in_progress() {
        let pool = pool(None);
        let checkout = pool.checkout(Host("a"), MockTransport::single().connector(MockRequest));

        sweep(&pool);
        assert_eq!(len(&pool), 1);

        drop(checkout);
        settle().await;
    }

    #[tokio::test]
    async fn sweep_forgets_failed_connections() {
        let pool = pool(None);
        let connector = MockTransport::error().connector(MockRequest);
        pool.checkout(Host("a"), connector).await.unwrap_err();

        sweep(&pool);
        assert_eq!(len(&pool), 0);
    }

    /// Check out "b" after the connection to "a" has closed, and count the keys.
    async fn len_after_next_checkout(sweep_interval: Option<Duration>) -> usize {
        let pool = Pool::new(ConnectionManagerConfig {
            sweep_interval,
            ..Default::default()
        });
        let conn = connect(&pool, "a").await;
        conn.close();
        drop(conn);
        settle().await;

        let _conn = connect(&pool, "b").await;
        len(&pool)
    }

    #[tokio::test]
    async fn checkout_sweeps_when_due() {
        assert_eq!(len_after_next_checkout(Some(Duration::ZERO)).await, 1);
    }

    #[tokio::test]
    async fn checkout_does_not_sweep_early() {
        assert_eq!(len_after_next_checkout(Some(Duration::MAX)).await, 2);
    }

    #[tokio::test]
    async fn checkout_does_not_sweep_without_an_interval() {
        assert_eq!(len_after_next_checkout(None).await, 2);
    }
}
