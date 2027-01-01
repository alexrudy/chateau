use std::{
    collections::VecDeque,
    marker::PhantomData,
    time::{Duration, Instant},
};

use tracing::trace;

use super::PoolableConnection;
use super::metrics::{IdleGuard, PoolMetrics};

#[derive(Debug)]
struct Idle<T> {
    at: Instant,
    inner: T,
    _guard: IdleGuard,
}

impl<T> Idle<T> {
    fn new(inner: T, guard: IdleGuard) -> Self {
        Self {
            at: Instant::now(),
            inner,
            _guard: guard,
        }
    }
}

/// Connections which became idle before this instant have expired. `None` if
/// connections do not expire, which a timeout of zero also means.
fn expired_before(idle_timeout: Option<Duration>) -> Option<Instant> {
    idle_timeout
        .filter(|timeout| !timeout.is_zero())
        .and_then(|timeout| Instant::now().checked_sub(timeout))
}

#[derive(Debug)]
pub(super) struct IdleConnections<T, B> {
    inner: VecDeque<Idle<T>>,
    metrics: PoolMetrics,
    _marker: PhantomData<fn(B)>,
}

impl<T, B> Default for IdleConnections<T, B> {
    fn default() -> Self {
        Self::new(PoolMetrics::default())
    }
}

impl<T, B> IdleConnections<T, B> {
    pub(super) fn new(metrics: PoolMetrics) -> Self {
        Self {
            inner: VecDeque::new(),
            metrics,
            _marker: PhantomData,
        }
    }

    pub(super) fn push(&mut self, inner: T, max_idle: Option<usize>) {
        self.inner.push_front(Idle::new(inner, self.metrics.idle()));
        if let Some(max_idle) = max_idle {
            self.metrics
                .discarded("over_limit", self.len().saturating_sub(max_idle));
            self.inner.truncate(max_idle);
        }
    }

    pub(super) fn pop(&mut self, idle_timeout: Option<Duration>) -> Option<T>
    where
        T: PoolableConnection<B>,
        B: Send + 'static,
    {
        let mut empty = false;
        let mut idle_entry = None;

        if !self.is_empty() {
            let expired = expired_before(idle_timeout);

            trace!("checking {} idle connections", self.len());

            while let Some(entry) = self.inner.pop_front() {
                if expired.is_some_and(|expired| entry.at < expired) {
                    trace!("found expired connection");
                    // The rest have been idle for longer, so they are cleared below.
                    self.metrics.discarded("expired", 1 + self.len());
                    empty = true;
                    break;
                }

                if entry.inner.is_open() {
                    trace!("found idle connection");
                    idle_entry = Some(entry.inner);
                    break;
                } else {
                    trace!("found closed connection");
                    self.metrics.discarded("closed", 1);
                }
            }

            empty |= self.is_empty();
        }

        if empty {
            self.clear();
        }

        idle_entry
    }

    /// Drop the connections which have expired or closed.
    pub(super) fn prune(&mut self, idle_timeout: Option<Duration>)
    where
        T: PoolableConnection<B>,
        B: Send + 'static,
    {
        let expired = expired_before(idle_timeout);
        let mut expired_count = 0;
        let mut closed_count = 0;
        self.inner.retain(|entry| {
            if expired.is_some_and(|expired| entry.at < expired) {
                expired_count += 1;
                false
            } else if !entry.inner.is_open() {
                closed_count += 1;
                false
            } else {
                true
            }
        });
        self.metrics.discarded("expired", expired_count);
        self.metrics.discarded("closed", closed_count);
    }

    pub(super) fn len(&self) -> usize {
        self.inner.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.inner.clear();
    }
}

#[cfg(all(test, feature = "mock"))]
mod test {
    use std::thread;

    use super::*;
    use crate::client::conn::protocol::mock::MockSender;

    #[test]
    fn verify_idle() {
        let conn = MockSender::single();
        let idle = Idle::new(conn, PoolMetrics::default().idle());

        let dbg = format!("{idle:?}");
        assert!(dbg.starts_with("Idle { at: Instant {"));
    }

    #[test]
    fn verify_idle_connections() {
        let mut idle = IdleConnections::default();
        assert_eq!(idle.len(), 0);
        assert!(idle.is_empty());

        let conn = MockSender::single();
        idle.push(conn, None);

        assert_eq!(idle.len(), 1);
        assert!(!idle.is_empty());

        let conn = idle.pop(None);
        assert!(conn.is_some());
        assert_eq!(idle.len(), 0);
        assert!(idle.is_empty());
    }

    #[test]
    fn test_idle_connections() {
        let mut idle = IdleConnections::default();
        assert_eq!(idle.len(), 0);

        let conn1 = MockSender::single();
        let conn2 = MockSender::single();
        let conn3 = MockSender::single();

        idle.push(conn1, None);
        idle.push(conn2, None);
        idle.push(conn3, None);

        assert_eq!(idle.len(), 3);

        let conn = idle.pop(None);
        assert!(conn.is_some());
        assert_eq!(idle.len(), 2);

        let conn = idle.pop(None);
        assert!(conn.is_some());
        assert_eq!(idle.len(), 1);

        let conn = idle.pop(None);
        assert!(conn.is_some());
        assert_eq!(idle.len(), 0);

        let conn = idle.pop(None);
        assert!(conn.is_none());
        assert_eq!(idle.len(), 0);
    }

    #[test]
    fn test_idle_connections_with_timeout() {
        let mut idle = IdleConnections::default();
        assert_eq!(idle.len(), 0);

        let conn1 = MockSender::single();
        let conn2 = MockSender::single();
        let conn3 = MockSender::single();

        idle.push(conn1, None);
        idle.push(conn2, None);
        idle.push(conn3, None);

        assert_eq!(idle.len(), 3);

        let conn = idle.pop(Some(Duration::from_secs(1)));
        assert!(conn.is_some());
        assert_eq!(idle.len(), 2);

        let conn = idle.pop(Some(Duration::from_secs(1)));
        assert!(conn.is_some());
        assert_eq!(idle.len(), 1);

        let conn = idle.pop(Some(Duration::from_secs(1)));
        assert!(conn.is_some());
        assert_eq!(idle.len(), 0);

        let conn = idle.pop(Some(Duration::from_secs(1)));
        assert!(conn.is_none());
        assert_eq!(idle.len(), 0);
    }

    #[test]
    fn test_idle_connections_with_timeout_expired() {
        let mut idle = IdleConnections::default();
        assert_eq!(idle.len(), 0);

        let conn1 = MockSender::single();
        let conn2 = MockSender::single();
        let conn3 = MockSender::single();

        idle.push(conn1, None);
        idle.push(conn2, None);
        idle.push(conn3, None);

        assert_eq!(idle.len(), 3);

        thread::sleep(Duration::from_millis(10));

        let conn = idle.pop(Some(Duration::from_millis(1)));
        assert!(conn.is_none());
        assert_eq!(idle.len(), 0);
    }

    #[test]
    fn test_idle_connections_enforce_max() {
        let mut idle = IdleConnections::default();
        assert_eq!(idle.len(), 0);

        let conn1 = MockSender::single();
        let conn2 = MockSender::single();
        let conn3 = MockSender::single();

        idle.push(conn1, Some(2));
        idle.push(conn2, Some(2));
        idle.push(conn3, Some(2));

        assert_eq!(idle.len(), 2);

        let conn = idle.pop(None);
        assert!(conn.is_some());
        assert_eq!(idle.len(), 1);
    }
}
