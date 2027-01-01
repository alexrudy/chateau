//! Connection pool management for a single connection "target"
//!
//! Connection managers manage each connection target (usually a host)
//! and maintain the bookeeping necessary to provide connection sharing
//! and re-use.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::sync::oneshot::Receiver;
use tokio::sync::oneshot::Sender;
use tracing::trace;

use crate::client::conn::Connector;
use crate::client::conn::Protocol;
use crate::client::conn::Transport;

use super::IdleConnections;
use super::PoolableConnection;
use super::Pooled;
use super::Token;
use super::key::TokenCounter;
use super::lock::ArcMutex;
use super::lock::ArcMutexGuard;
use super::lock::WeakMutex;
use super::metrics::PoolMetrics;

pub use super::checkout::Checkout;

/// Configuration for a connection pool.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(::serde::Serialize, ::serde::Deserialize))]
#[non_exhaustive]
pub struct ConnectionManagerConfig {
    /// The maximum idle duration of a connection.
    pub idle_timeout: Option<Duration>,

    /// The maximum number of idle connections per host.
    pub max_idle_per_host: usize,

    /// Should in-progress connections continue after they get pre-empted by a new connection?
    pub continue_after_preemption: bool,

    /// The maximum number of simultaneous connection attempts to this host.
    ///
    /// This bounds how many connectors may be actively connecting at once,
    /// regardless of how many checkouts are queued up. It is similar in
    /// spirit to [`max_idle_per_host`](Self::max_idle_per_host), but may
    /// reasonably be set larger, since it limits work in progress rather
    /// than connections held open at rest. `None` means there is no limit.
    pub max_connecting_per_host: Option<usize>,

    /// A name for this pool, used as the `pool` label on its metrics.
    ///
    /// Use a fixed name, not one built from a host or address, because metrics
    /// are kept for every name ever used. Without a name, the pool emits no
    /// metrics unless they are enabled for the whole program with
    /// `chateau::metrics::set_unnamed_pools`. This has no effect unless the
    /// `metrics` feature is enabled.
    pub name: Option<Cow<'static, str>>,

    /// How often a pool looks for hosts which are no longer in use, to forget
    /// them and close their expired connections.
    ///
    /// This is the minimum time between sweeps, which happen during a checkout
    /// for any host. Zero means every checkout, and `None` means never. It has
    /// no effect on a connection manager used without a pool, which only has
    /// one host.
    #[cfg_attr(feature = "serde", serde(default = "default_sweep_interval"))]
    pub sweep_interval: Option<Duration>,
}

fn default_sweep_interval() -> Option<Duration> {
    Some(Duration::from_secs(60))
}

impl Default for ConnectionManagerConfig {
    fn default() -> Self {
        Self {
            idle_timeout: Some(Duration::from_secs(90)),
            max_idle_per_host: 32,
            continue_after_preemption: true,
            max_connecting_per_host: None,
            name: None,
            sweep_interval: default_sweep_interval(),
        }
    }
}

/// Manage a group of connections targeting the same host.
///
/// This is the unit of work for a connection pool, and manages connection
/// sharing, idle connections, and connection bookkeeping.
#[derive(Debug)]
pub struct ConnectionManager<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    inner: ArcMutex<InnerConnectionManager<C, R>>,
}

impl<C, R> Clone for ConnectionManager<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<C, R> ConnectionManager<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    /// Create a new connection manager with the given configuration.
    pub fn new(config: impl Into<Arc<ConnectionManagerConfig>>) -> Self {
        Self {
            inner: InnerConnectionManager::new(config),
        }
    }

    /// Checkout a connection from this connection manager, using the given
    /// connector.
    pub fn checkout<T, P>(&self, connector: Connector<T, P, R>) -> Checkout<T, P, R>
    where
        T: Transport<R> + Send,
        P: Protocol<T::IO, R, Connection = C> + Send + 'static,
    {
        InnerConnectionManager::checkout(&mut self.inner.lock(), connector)
    }

    /// Drop idle connections which have expired or closed, and return `true`
    /// if that leaves nothing worth keeping this manager for.
    ///
    /// Checkouts, and connections which will come back here, refer to their
    /// manager. While there are any, it is in use, and is left alone.
    pub(super) fn prune(&mut self) -> bool {
        self.inner.get_mut().is_some_and(|inner| {
            inner.idle.prune(inner.config.idle_timeout);
            inner.idle.is_empty()
        })
    }
}

/// A checkout's place in line to establish a shared connection.
#[derive(Debug)]
struct Turn {
    token: Token,
    /// Dropped to tell the checkout to start connecting. `None` if it never
    /// had to wait.
    start: Option<Sender<()>>,
}

/// Manage a set of connections in the pool
#[derive(Debug)]
pub(super) struct InnerConnectionManager<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    /// Checkouts which will accept a connection returned to this manager.
    waiting: VecDeque<Sender<Pooled<C, R>>>,
    /// Checkouts taking turns to establish a connection which is expected to
    /// be shared. The first is connecting, and the rest wait for it. When
    /// this is empty, nobody needs to wait.
    line: VecDeque<Turn>,
    /// Identifies checkouts, so they can find their place in `line`.
    tokens: TokenCounter,
    idle: IdleConnections<C, R>,
    config: Arc<ConnectionManagerConfig>,
    metrics: PoolMetrics,
    /// Limits the number of simultaneous connection attempts to this host.
    /// `None` when [`ConnectionManagerConfig::max_connecting_per_host`] is
    /// unset, meaning there is no limit.
    connecting_permits: Option<Arc<Semaphore>>,
}

impl<C, R> InnerConnectionManager<C, R>
where
    C: PoolableConnection<R>,
    R: Send + 'static,
{
    /// Creates a new connection manager with the given configuration.
    fn new(config: impl Into<Arc<ConnectionManagerConfig>>) -> ArcMutex<Self> {
        let config = config.into();
        let connecting_permits = config
            .max_connecting_per_host
            .map(|limit| Arc::new(Semaphore::new(limit)));

        let metrics = PoolMetrics::new(&config);

        ArcMutex::new(Self {
            waiting: VecDeque::new(),
            line: VecDeque::new(),
            tokens: TokenCounter::default(),
            idle: IdleConnections::new(metrics.clone()),
            config,
            metrics,
            connecting_permits,
        })
    }

    /// Checks out a connection from the connection manager.
    fn checkout<T, P>(
        manager: &mut ArcMutexGuard<Self>,
        connector: Connector<T, P, R>,
    ) -> Checkout<T, P, R>
    where
        T: Transport<R> + Send,
        P: Protocol<T::IO, R, Connection = C> + Send + 'static,
    {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let multiplex = connector.multiplex();
        if let Some(connection) = manager.pop() {
            trace!("connection found in pool");
            let request = connector.into_request();
            return Checkout::new_connected(
                manager.downgrade(),
                rx,
                connection,
                request,
                manager.metrics.clone(),
            );
        }

        trace!("checkout interested in pooled connections");
        manager.waiting.push_back(tx);
        let token = manager.tokens.issue();

        // Only make others wait for us if we can multiplex our connection,
        // but wait for anyone who is already ahead of us either way.
        let turn = if multiplex || !manager.line.is_empty() {
            manager.join(token)
        } else {
            None
        };

        if let Some(turn) = turn {
            trace!("connection in progress elsewhere, will wait");
            Checkout::new_connecting(
                token,
                manager.downgrade(),
                rx,
                turn,
                connector,
                manager.connecting_permits.clone(),
                manager.metrics.clone(),
            )
        } else {
            trace!("connecting to host");
            Checkout::new_idle(
                token,
                manager.downgrade(),
                rx,
                connector,
                &manager.config,
                manager.connecting_permits.clone(),
                manager.metrics.clone(),
            )
        }
    }

    /// Join the back of the line. If someone is ahead, returns a channel
    /// which closes when it is our turn to connect.
    fn join(&mut self, token: Token) -> Option<Receiver<()>> {
        let (start, turn) = tokio::sync::oneshot::channel();
        let follows = !self.line.is_empty();
        self.line.push_back(Turn {
            token,
            start: follows.then_some(start),
        });
        follows.then_some(turn)
    }

    /// Give up a place in line, because the checkout has finished or been
    /// abandoned. This does nothing if it has no place.
    ///
    /// If it was first, only the next in line starts connecting. Releasing
    /// everyone would turn a single failure into a thundering herd of
    /// simultaneous connection attempts.
    pub(super) fn leave(&mut self, token: Token) {
        self.waiting.retain(|waiter| !waiter.is_closed());

        let Some(index) = self.line.iter().position(|turn| turn.token == token) else {
            return;
        };
        self.line.remove(index);

        if index == 0 {
            if let Some(next) = self.line.front_mut() {
                trace!("releasing next checkout in line");
                next.start = None;
            }
        }
    }

    /// Tell everyone in line to stop waiting.
    fn release_all(&mut self) {
        if !self.line.is_empty() {
            trace!(waiters=%self.line.len(), "releasing everyone in line");
        }
        self.line.clear();
    }

    /// Mark a connection as connected, but not done with the handshake.
    ///
    /// If it can be shared, new connection attempts will wait for it to
    /// complete the handshake and re-use it.
    pub(in crate::client) fn connected_in_handshake(&mut self, token: Token, multiplex: bool) {
        if multiplex {
            // We may only have found this out now (e.g. through ALPN).
            if self.line.is_empty() {
                self.join(token);
            }
        } else if self.line.front().is_some_and(|turn| turn.token == token) {
            // We can't share this connection after all, so everyone waiting
            // for it should start their own, and shouldn't be handed this one.
            self.waiting.clear();
            self.release_all();
        }
    }

    /// Push a connection back onto this manager
    //TODO: If arbitrary self types ever stabilize, this could use them.
    pub(super) fn push(&mut self, mut connection: C, manager: &WeakMutex<Self>) {
        let _span = tracing::trace_span!("manager::push").entered();
        let shared = connection.can_share();

        trace!(waiters=%self.waiting.len(), "walking waiters");

        while let Some(waiter) = self.waiting.pop_front() {
            if waiter.is_closed() {
                trace!("skipping closed waiter");
                continue;
            }

            if let Some(conn) = connection.reuse() {
                trace!("re-usable connection will be sent to waiter");
                let pooled = Pooled {
                    connection: Some(conn),
                    manager: manager.clone(),
                };

                if waiter.send(pooled).is_err() {
                    trace!("waiter closed, skipping");
                    continue;
                };
            } else {
                trace!("connection not re-usable, but will be sent to waiter");
                let pooled = Pooled {
                    connection: Some(connection),
                    manager: manager.clone(),
                };

                let Err(pooled) = waiter.send(pooled) else {
                    trace!("connection sent");
                    return;
                };

                trace!("waiter closed, continuing");
                connection = pooled.take();
            }
        }

        trace!("push idle connection");
        self.idle
            .push(connection, Some(self.config.max_idle_per_host));

        // Release only after sending, so that nobody starts connecting while
        // this connection is on its way to them.
        if shared {
            self.release_all();
        }
    }

    pub(super) fn pop(&mut self) -> Option<C> {
        self.idle.pop(self.config.idle_timeout)
    }
}

#[cfg(all(test, feature = "mock"))]
mod leader_follower;

#[cfg(all(test, feature = "mock", feature = "metrics"))]
mod metrics;

#[cfg(all(test, feature = "mock"))]
mod tests {

    use std::time::Duration;

    use futures::FutureExt as _;

    use crate::client::conn::transport::mock::MockConnectionError;

    use super::*;
    use crate::client::conn::connector::Error;
    use crate::client::conn::protocol::mock::{MockProtocol, MockRequest, MockSender};
    use crate::client::conn::stream::mock::MockStream;
    use crate::client::conn::transport::mock::MockTransport;

    #[tokio::test]
    async fn checkout_simple() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let conn = manager
            .checkout(MockTransport::single().connector(MockRequest))
            .await
            .unwrap();

        assert!(conn.is_open());
        let cid = conn.id();
        drop(conn);

        let conn = manager
            .checkout(MockTransport::single().connector(MockRequest))
            .await
            .unwrap();

        assert!(conn.is_open());
        assert_eq!(conn.id(), cid, "connection should be re-used");
        conn.close();
        drop(conn);

        let c2 = manager
            .checkout(MockTransport::single().connector(MockRequest))
            .await
            .unwrap();

        assert!(c2.is_open());
        assert_ne!(c2.id(), cid, "connection should not be re-used");
    }

    #[tokio::test]
    async fn checkout_multiplex() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let conn = manager
            .checkout(MockTransport::reusable().connector(MockRequest))
            .await
            .unwrap();

        assert!(conn.is_open());
        let cid = conn.id();
        drop(conn);

        let conn = manager
            .checkout(MockTransport::reusable().connector(MockRequest))
            .await
            .unwrap();

        assert!(conn.is_open());
        assert_eq!(conn.id(), cid, "connection should be re-used");
        conn.close();
        drop(conn);

        let conn = manager
            .checkout(MockTransport::reusable().connector(MockRequest))
            .await
            .unwrap();
        assert!(conn.is_open());
        assert_ne!(conn.id(), cid, "connection should not be re-used");
    }

    #[tokio::test]
    async fn checkout_multiplex_contended() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let (tx, rx) = tokio::sync::oneshot::channel();

        let mut checkout_a =
            std::pin::pin!(manager.checkout(MockTransport::channel(rx).connector(MockRequest),));

        assert!(futures::poll!(&mut checkout_a).is_pending());

        let mut checkout_b =
            std::pin::pin!(manager.checkout(MockTransport::reusable().connector(MockRequest),));

        assert!(futures::poll!(&mut checkout_b).is_pending());
        assert!(tx.send(MockStream::reusable()).is_ok());
        assert!(futures::poll!(&mut checkout_b).is_pending());

        let conn_a = checkout_a.await.unwrap();
        assert!(conn_a.is_open());

        let conn_b = checkout_b.await.unwrap();
        assert!(conn_b.is_open());
        assert_eq!(conn_b.id(), conn_a.id(), "connection should be re-used");
    }

    #[tokio::test]
    async fn checkout_idle_returned() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let conn = MockSender::single();

        let first_id = conn.id();

        let checkout = manager.checkout(MockTransport::single().connector(MockRequest));

        // Return the connection to the pool, sending it out to the new checkout
        // that is waiting, cancelling the checkout connect.

        manager
            .inner
            .lock()
            .push(conn, &WeakMutex::downgrade(&manager.inner));

        let conn = checkout.now_or_never().unwrap().unwrap();

        assert!(conn.is_open());
        assert_eq!(conn.id(), first_id, "connection should be re-used");
    }

    #[tokio::test]
    async fn checkout_idle_connected() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let conn_first = MockSender::single();

        let first_id = conn_first.id();

        tracing::debug!("Checkout from pool");

        let checkout = manager.checkout(MockTransport::single().connector(MockRequest));

        tracing::debug!("Checking interest");

        // At least one connection should be happening / waiting.
        assert!(
            !manager.inner.lock().waiting.is_empty(),
            "No connections are waiting"
        );

        tracing::debug!("Resolving checkout");

        let conn = checkout.now_or_never().unwrap().unwrap();

        tracing::debug!("Inserting original connection");
        // Return the connection to the pool, sending it out to the new checkout
        // that is waiting, cancelling the checkout connect.
        manager
            .inner
            .lock()
            .push(conn_first, &WeakMutex::downgrade(&manager.inner));

        assert!(conn.is_open());
        assert_ne!(conn.id(), first_id, "connection should not be re-used");
    }

    #[tokio::test]
    async fn checkout_drop_pool_recover() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let start = manager.checkout(MockTransport::reusable().connector(MockRequest));
        let checkout = manager.checkout(MockTransport::reusable().connector(MockRequest));

        drop(start);
        drop(manager);

        assert!(checkout.now_or_never().unwrap().is_ok());
    }

    #[tokio::test]
    async fn checkout_drop_pool() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let checkout = manager.checkout(MockTransport::reusable().connector(MockRequest));

        drop(manager);

        assert!(checkout.now_or_never().unwrap().is_ok());
    }

    #[tokio::test]
    async fn checkout_connection_error() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let checkout = manager.checkout(MockTransport::error().connector(MockRequest));

        let outcome = checkout.now_or_never().unwrap();
        let error = outcome.unwrap_err();
        assert!(matches!(error, Error::Connecting(MockConnectionError)));
    }

    #[tokio::test]
    async fn checkout_pool_cloned() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });
        let other = manager.clone();

        let conn = manager
            .checkout(MockTransport::single().connector(MockRequest))
            .await
            .unwrap();

        assert!(conn.is_open());
        let cid = conn.id();
        drop(conn);

        let conn = other
            .checkout(MockTransport::single().connector(MockRequest))
            .await
            .unwrap();

        assert!(conn.is_open());
        assert_eq!(conn.id(), cid, "connection should be re-used");
        conn.close();
        drop(conn);

        let c2 = manager
            .checkout(MockTransport::single().connector(MockRequest))
            .await
            .unwrap();

        assert!(c2.is_open());
        assert_ne!(c2.id(), cid, "connection should not be re-used");
    }

    #[tokio::test]
    async fn checkout_delayed_drop() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: true,
            ..Default::default()
        });

        let conn = manager
            .checkout(MockTransport::single().connector(MockRequest))
            .await
            .unwrap();

        assert!(conn.is_open());
        let cid = conn.id();

        let checkout = manager.checkout(MockTransport::single().connector(MockRequest));

        drop(conn);
        let conn = checkout.await.unwrap();
        assert!(conn.is_open());
        assert_eq!(cid, conn.id());

        assert_eq!(manager.inner.lock().idle.len(), 1);
    }

    /// If the leading connection attempt fails before ever reaching the
    /// handshake stage (so `connected_in_handshake` is never called), any
    /// checkouts that queued up waiting for it must be released so they can
    /// fall back to their own connection attempts, rather than hang forever
    /// waiting on a connection that will never arrive.
    #[tokio::test]
    async fn checkout_connection_failure_releases_waiters() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let (stream_tx, stream_rx) = tokio::sync::oneshot::channel();

        // The leader uses a `Channel` transport, which reports that it can be
        // reused, so the manager will eagerly mark itself as `connecting` and
        // queue up the follower to wait for this connection instead of
        // connecting on its own.
        let leader = manager.checkout(MockTransport::channel(stream_rx).connector(MockRequest));
        let follower = manager.checkout(MockTransport::reusable().connector(MockRequest));

        assert_eq!(
            manager.inner.lock().waiting.len(),
            2,
            "leader and follower should both be queued waiting"
        );

        // Fail the leader's connection attempt before it ever reaches the
        // handshake, so `connected_in_handshake` is never invoked.
        drop(stream_tx);
        let leader_result = leader.await;
        assert!(leader_result.is_err(), "leader should fail to connect");

        // The follower must be released rather than hang forever waiting on a
        // connection that will never arrive, and should fall back on its own
        // connection attempt instead.
        let follower_result = tokio::time::timeout(Duration::from_secs(1), follower)
            .await
            .expect("follower should not hang waiting on the failed leader");
        assert!(follower_result.unwrap().is_open());
    }

    /// A variant of [`checkout_connection_failure_releases_waiters`] which
    /// verifies that the follower is actually woken up by the release, rather
    /// than merely being observed as released the next time it happens to be
    /// polled.
    #[tokio::test]
    async fn checkout_connection_failure_wakes_waiting_checkout() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let (stream_tx, stream_rx) = tokio::sync::oneshot::channel();

        let leader = manager.checkout(MockTransport::channel(stream_rx).connector(MockRequest));
        let follower = manager.checkout(MockTransport::reusable().connector(MockRequest));

        // Spawn the follower onto its own task, so it can only make progress
        // if something wakes it up; we are not polling it ourselves.
        let follower_task = tokio::spawn(follower);

        // Give the spawned task a chance to run and register its waker while
        // pending on the leader.
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        drop(stream_tx);
        let leader_result = leader.await;
        assert!(leader_result.is_err(), "leader should fail to connect");

        let follower_result = tokio::time::timeout(Duration::from_secs(1), follower_task)
            .await
            .expect("follower task should be woken and complete promptly")
            .expect("follower task should not panic");

        assert!(follower_result.unwrap().is_open());
    }

    /// When a connection attempt fails with multiple checkouts queued up
    /// behind it, only one of them should be released to attempt its own
    /// connection; the rest should remain queued behind that one, as if it
    /// were the new leader. This avoids turning a single failure into a
    /// thundering herd of simultaneous connection attempts. If that newly
    /// released checkout also fails, it releases the next one in turn.
    #[tokio::test]
    async fn checkout_connection_failure_releases_one_waiter_at_a_time() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let (leader_tx, leader_rx) = tokio::sync::oneshot::channel();
        let (follower_a_tx, follower_a_rx) = tokio::sync::oneshot::channel();

        let mut leader = std::pin::pin!(
            manager.checkout(MockTransport::channel(leader_rx).connector(MockRequest))
        );
        assert!(futures::poll!(&mut leader).is_pending());

        let mut follower_a = std::pin::pin!(
            manager.checkout(MockTransport::channel(follower_a_rx).connector(MockRequest))
        );
        assert!(futures::poll!(&mut follower_a).is_pending());

        let mut follower_b =
            std::pin::pin!(manager.checkout(MockTransport::reusable().connector(MockRequest)));
        assert!(futures::poll!(&mut follower_b).is_pending());

        assert_eq!(
            manager.inner.lock().waiting.len(),
            3,
            "leader and both followers should be queued waiting"
        );

        // Fail the leader. Only `follower_a` should be released to attempt
        // its own connection; `follower_b` must remain queued.
        drop(leader_tx);
        let leader_result = leader.await;
        assert!(leader_result.is_err(), "leader should fail to connect");

        assert_eq!(
            manager.inner.lock().line.len(),
            2,
            "follower_a should now lead, with follower_b behind it"
        );

        // `follower_b` must still be untouched: nobody has released it yet,
        // so it should still just be waiting, not attempting its own
        // connection (which would resolve immediately for a reusable mock
        // transport).
        assert!(futures::poll!(&mut follower_b).is_pending());

        // `follower_a` has been promoted and should now be driving its own
        // (still-blocked) connection attempt, rather than resolving.
        assert!(futures::poll!(&mut follower_a).is_pending());

        // Fail `follower_a`'s own connection attempt too. This should, in
        // turn, release `follower_b`.
        drop(follower_a_tx);
        let follower_a_result = follower_a.await;
        assert!(
            follower_a_result.is_err(),
            "follower_a should fail to connect"
        );

        assert_eq!(
            manager.inner.lock().line.len(),
            1,
            "follower_b should lead after follower_a also failed"
        );

        let follower_b_result = tokio::time::timeout(Duration::from_secs(1), follower_b)
            .await
            .expect("follower_b should not hang once released");
        assert!(follower_b_result.unwrap().is_open());
    }

    /// If the protocol eagerly reports that it can multiplex, but once
    /// connected decides that this particular connection cannot actually be
    /// shared, any checkouts that queued up waiting for it must fall back on
    /// their own connection attempts.
    #[tokio::test]
    async fn checkout_multiplex_ready_false_releases_waiters() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let leader_connector = Connector::new(
            MockTransport::reusable(),
            MockProtocol::new(true).with_multiplex_ready(false),
            MockRequest,
        );

        let leader = manager.checkout(leader_connector);
        let follower = manager.checkout(MockTransport::reusable().connector(MockRequest));

        assert_eq!(
            manager.inner.lock().waiting.len(),
            2,
            "leader and follower should both be queued waiting"
        );

        let leader_conn = leader.await.unwrap();
        assert!(leader_conn.is_open());

        // The follower should not have received the leader's connection,
        // since it turned out not to be shareable; instead it should have
        // connected on its own.
        let follower_conn = tokio::time::timeout(Duration::from_secs(1), follower)
            .await
            .expect("follower should not hang waiting on a non-multiplexed leader")
            .unwrap();
        assert!(follower_conn.is_open());
        assert_ne!(
            follower_conn.id(),
            leader_conn.id(),
            "follower should have connected on its own, not shared the leader's connection"
        );
    }

    /// If the checkout responsible for the manager's shared connecting
    /// state (the leader) is abandoned before its connection attempt ever
    /// finishes (e.g. because its caller lost a select race, hit a timeout,
    /// or otherwise dropped it), any checkouts that queued up waiting for it
    /// must be released, rather than hang forever waiting on a connection
    /// attempt that will never resume.
    #[tokio::test]
    async fn checkout_leader_abandoned_releases_waiters() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let (_stream_tx, stream_rx) = tokio::sync::oneshot::channel();

        let leader = manager.checkout(MockTransport::channel(stream_rx).connector(MockRequest));
        let follower = manager.checkout(MockTransport::reusable().connector(MockRequest));

        assert_eq!(
            manager.inner.lock().waiting.len(),
            2,
            "leader and follower should both be queued waiting"
        );

        // Abandon the leader entirely, without ever polling it to
        // completion, as if its caller lost interest.
        drop(leader);

        let follower_result = tokio::time::timeout(Duration::from_secs(1), follower)
            .await
            .expect("follower should not hang waiting on an abandoned leader");
        assert!(follower_result.unwrap().is_open());

        assert!(
            manager.inner.lock().line.is_empty(),
            "nobody should be left in line"
        );
    }

    /// Dropping a checkout that was only waiting on someone else's
    /// connection (a follower, not the leader) must not disrupt the leader
    /// or any other followers: the leader's connection attempt is still
    /// healthy and may still be shared.
    #[tokio::test]
    async fn checkout_follower_drop_does_not_disrupt_leader_or_other_waiters() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            ..Default::default()
        });

        let (stream_tx, stream_rx) = tokio::sync::oneshot::channel();

        let mut leader = std::pin::pin!(
            manager.checkout(MockTransport::channel(stream_rx).connector(MockRequest))
        );
        assert!(futures::poll!(&mut leader).is_pending());

        let follower_a = manager.checkout(MockTransport::reusable().connector(MockRequest));
        let follower_b = manager.checkout(MockTransport::reusable().connector(MockRequest));

        // follower_a's own caller gives up on it, but the leader's
        // connection attempt is still healthy and in progress, so
        // follower_b should still be served by it.
        drop(follower_a);

        assert!(stream_tx.send(MockStream::reusable()).is_ok());

        let leader_conn = leader.await.unwrap();
        assert!(leader_conn.is_open());

        let follower_b_conn = tokio::time::timeout(Duration::from_secs(1), follower_b)
            .await
            .expect("follower_b should not hang")
            .unwrap();

        assert_eq!(
            follower_b_conn.id(),
            leader_conn.id(),
            "follower_b should still share the leader's connection despite follower_a's drop"
        );
    }

    /// `max_connecting_per_host` should bound how many connectors are
    /// actively attempting a connection at once, even when nothing else
    /// would otherwise make them wait behind one another (e.g. because they
    /// are not multiplexable, so each would normally become its own
    /// independent leader).
    #[tokio::test]
    async fn checkout_limits_simultaneous_connection_attempts() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            max_connecting_per_host: Some(1),
            ..Default::default()
        });

        let (tx_a, rx_a) = tokio::sync::oneshot::channel();

        let connector_a = Connector::new(
            MockTransport::channel(rx_a),
            MockProtocol::new(false),
            MockRequest,
        );
        let connector_b = Connector::new(
            MockTransport::single(),
            MockProtocol::new(false),
            MockRequest,
        );

        let mut checkout_a = std::pin::pin!(manager.checkout(connector_a));
        let mut checkout_b = std::pin::pin!(manager.checkout(connector_b));

        // Neither connection is multiplexable, so absent the semaphore both
        // would be independent "leaders" free to connect simultaneously.
        // checkout_a acquires the only permit and then blocks on its own
        // (channel-controlled) transport.
        assert!(futures::poll!(&mut checkout_a).is_pending());

        // checkout_b's transport (`MockTransport::single`) resolves
        // immediately once polled -- as proven by other tests -- so the
        // only reason it can still be `Pending` here is that it could not
        // acquire a permit.
        assert!(futures::poll!(&mut checkout_b).is_pending());

        // Finish checkout_a, releasing its permit.
        assert!(tx_a.send(MockStream::single()).is_ok());
        let conn_a = checkout_a.await.unwrap();
        assert!(conn_a.is_open());

        // Now that a permit is free, checkout_b should be able to acquire
        // it and complete right away.
        let conn_b = tokio::time::timeout(Duration::from_secs(1), checkout_b)
            .await
            .expect("checkout_b should proceed once a permit frees up")
            .unwrap();
        assert!(conn_b.is_open());
    }

    /// When a non-shareable leader releases its entire queue of waiters at
    /// once (see `checkout_multiplex_ready_false_releases_waiters`), the
    /// connecting-attempt semaphore should still ensure that only one of
    /// them actually drives a connection attempt at a time.
    #[tokio::test]
    async fn checkout_connecting_limit_throttles_full_queue_release() {
        let _ = tracing_subscriber::fmt::try_init();

        let manager = ConnectionManager::<MockSender, MockRequest>::new(ConnectionManagerConfig {
            idle_timeout: Some(Duration::from_secs(10)),
            max_idle_per_host: 5,
            continue_after_preemption: false,
            max_connecting_per_host: Some(1),
            ..Default::default()
        });

        let leader_connector = Connector::new(
            MockTransport::reusable(),
            MockProtocol::new(true).with_multiplex_ready(false),
            MockRequest,
        );
        let leader = manager.checkout(leader_connector);

        let (tx_a, rx_a) = tokio::sync::oneshot::channel();
        let (tx_b, rx_b) = tokio::sync::oneshot::channel();

        let follower_a_connector = Connector::new(
            MockTransport::channel(rx_a),
            MockProtocol::new(false),
            MockRequest,
        );
        let follower_b_connector = Connector::new(
            MockTransport::channel(rx_b),
            MockProtocol::new(false),
            MockRequest,
        );

        let mut follower_a = std::pin::pin!(manager.checkout(follower_a_connector));
        let mut follower_b = std::pin::pin!(manager.checkout(follower_b_connector));

        // Both followers are queued behind the leader, which is still
        // eagerly claiming it can be shared.
        assert!(futures::poll!(&mut follower_a).is_pending());
        assert!(futures::poll!(&mut follower_b).is_pending());

        // The leader succeeds, but turns out not to be shareable, so
        // `connected_in_handshake(false)` releases both followers at once.
        let leader_conn = leader.await.unwrap();
        assert!(leader_conn.is_open());

        // follower_a acquires the only permit, then blocks on its own
        // (channel-controlled) transport.
        assert!(futures::poll!(&mut follower_a).is_pending());

        // follower_b was released at the same time as follower_a, but must
        // still be unable to proceed, since the one permit is already held.
        assert!(futures::poll!(&mut follower_b).is_pending());

        // Finish follower_a, releasing its permit.
        assert!(tx_a.send(MockStream::single()).is_ok());
        let conn_a = follower_a.await.unwrap();
        assert!(conn_a.is_open());

        // Now follower_b should be able to acquire the freed permit.
        assert!(tx_b.send(MockStream::single()).is_ok());
        let conn_b = tokio::time::timeout(Duration::from_secs(1), follower_b)
            .await
            .expect("follower_b should proceed once a permit frees up")
            .unwrap();
        assert!(conn_b.is_open());
    }

    /// Preemption as seen through [`ConnectionManagerService`], which takes the
    /// request back from the checkout once it resolves.
    mod preemption {
        use std::collections::VecDeque;
        use std::task::{Context, Poll};

        use parking_lot::Mutex;
        use tokio::sync::{mpsc, oneshot};
        use tower::Service as _;

        use super::*;
        use crate::BoxFuture;
        use crate::client::conn::protocol::mock::{MockError, MockResponse};
        use crate::client::conn::stream::mock::StreamID;
        use crate::client::pool::Pooled;
        use crate::client::pool::service::ConnectionManagerService;

        /// A cloneable transport where each connection attempt waits until the
        /// test sends it a stream.
        #[derive(Clone, Default)]
        struct GatedTransport {
            gates: Arc<Mutex<VecDeque<oneshot::Receiver<MockStream>>>>,
        }

        impl GatedTransport {
            /// Add a gate for the next connection attempt which doesn't have one.
            fn gate(&self) -> oneshot::Sender<MockStream> {
                let (tx, rx) = oneshot::channel();
                self.gates.lock().push_back(rx);
                tx
            }

            /// Gates which no connection attempt has claimed yet.
            fn unclaimed(&self) -> usize {
                self.gates.lock().len()
            }

            /// Number of handles to this transport. A connector holds one until
            /// it calls `connect`.
            fn handles(&self) -> usize {
                Arc::strong_count(&self.gates)
            }
        }

        impl tower::Service<&MockRequest> for GatedTransport {
            type Response = MockStream;
            type Error = MockConnectionError;
            type Future = BoxFuture<'static, Result<MockStream, MockConnectionError>>;

            fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, _: &MockRequest) -> Self::Future {
                let gate = self.gates.lock().pop_front().expect("unexpected connect");
                Box::pin(async move { gate.await.map_err(|_| MockConnectionError) })
            }
        }

        type TestManager = ConnectionManager<MockSender, MockRequest>;

        /// A service using `manager`, which reports the ID of the connection used
        /// for each request.
        fn service(
            manager: &TestManager,
            transport: &GatedTransport,
        ) -> (
            impl tower::Service<
                MockRequest,
                Response = MockResponse,
                Error: std::fmt::Debug,
                Future: Send,
            >,
            mpsc::UnboundedReceiver<StreamID>,
        ) {
            let (used_tx, used_rx) = mpsc::unbounded_channel();
            let inner = tower::service_fn(
                move |(conn, _): (Pooled<MockSender, MockRequest>, MockRequest)| {
                    used_tx.send(conn.id()).unwrap();
                    std::future::ready(Ok::<_, MockError>(MockResponse))
                },
            );

            let mut service = ConnectionManagerService::new(
                transport.clone(),
                MockProtocol::new(false),
                inner,
                ConnectionManagerConfig::default(),
            );
            service.manager = Some(manager.clone());
            (service, used_rx)
        }

        fn manager(max_connecting_per_host: Option<usize>) -> TestManager {
            ConnectionManager::new(ConnectionManagerConfig {
                continue_after_preemption: true,
                max_connecting_per_host,
                ..Default::default()
            })
        }

        /// Hand a connection to the manager, as if another request had just
        /// finished with it.
        fn return_connection(manager: &TestManager) -> StreamID {
            let connection = MockSender::single();
            let id = connection.id();
            let mut inner = manager.inner.lock();
            let weak = inner.downgrade();
            inner.push(connection, &weak);
            id
        }

        async fn wait_for(what: &str, mut condition: impl FnMut() -> bool) {
            tokio::time::timeout(Duration::from_secs(1), async {
                while !condition() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
        }

        #[tokio::test]
        async fn started_attempt_continues_in_background() {
            let transport = GatedTransport::default();
            let gate = transport.gate();
            let manager = manager(None);
            let (mut service, mut used) = service(&manager, &transport);

            let mut response = Box::pin(service.call(MockRequest));
            assert!(futures::poll!(&mut response).is_pending());
            assert_eq!(transport.unclaimed(), 0, "attempt should have started");

            let returned = return_connection(&manager);
            response.await.unwrap();
            assert_eq!(used.recv().await, Some(returned));

            // Empty the pool, so anything found there later came from the
            // background attempt. The returned connection is in there twice:
            // `MockSender` leaves a clone idle, and the request gives its own back.
            wait_for("the returned connection to be idle", || {
                manager.inner.lock().idle.len() == 2
            })
            .await;
            while manager.inner.lock().pop().is_some() {}

            assert!(
                gate.send(MockStream::single()).is_ok(),
                "preempted connection attempt was dropped"
            );
            wait_for("the background connection to join the pool", || {
                manager.inner.lock().idle.len() == 1
            })
            .await;
        }

        /// Before `Transport::connect` is called, the attempt still needs the
        /// request, so preemption has to cancel it.
        #[tokio::test]
        async fn unstarted_attempt_is_cancelled() {
            let transport = GatedTransport::default();
            let manager = manager(Some(1));
            let (mut service, mut used) = service(&manager, &transport);

            // Take the only permit so the attempt can't start.
            let permits = manager.inner.lock().connecting_permits.clone().unwrap();
            let _permit = permits.try_acquire_owned().unwrap();
            let handles = transport.handles();

            let mut response = Box::pin(service.call(MockRequest));
            assert!(futures::poll!(&mut response).is_pending());
            assert_eq!(transport.handles(), handles + 1);

            let returned = return_connection(&manager);
            response.await.unwrap();
            assert_eq!(used.recv().await, Some(returned));

            assert_eq!(
                transport.handles(),
                handles,
                "attempt which can never start should have been dropped"
            );
        }

        /// A caller giving up is different from preemption: the checkout still
        /// has the request, so even an unstarted attempt can continue.
        #[tokio::test]
        async fn unstarted_attempt_continues_when_caller_gives_up() {
            let transport = GatedTransport::default();
            let gate = transport.gate();
            let manager = manager(Some(1));
            let (mut service, _used) = service(&manager, &transport);

            let permits = manager.inner.lock().connecting_permits.clone().unwrap();
            let permit = permits.try_acquire_owned().unwrap();

            let mut response = Box::pin(service.call(MockRequest));
            assert!(futures::poll!(&mut response).is_pending());
            assert_eq!(transport.unclaimed(), 1, "attempt should not have started");
            drop(response);

            drop(permit);
            wait_for("the attempt to start", || transport.unclaimed() == 0).await;
            assert!(gate.send(MockStream::single()).is_ok());
            wait_for("the connection to join the pool", || {
                manager.inner.lock().idle.len() == 1
            })
            .await;
        }
    }
}
