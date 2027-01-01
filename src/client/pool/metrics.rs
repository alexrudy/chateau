//! Recording what happens in a pool.
//!
//! These types exist whether or not the `metrics` feature is enabled, so that the pool
//! doesn't need to check. Without the feature, they record nothing.
//!
//! Metrics are looked up when something happens, not when the pool is created, because
//! a handle from before the recorder was installed never records anything.

use std::time::{Duration, Instant};

use super::manager::ConnectionManagerConfig;
use crate::client::conn::connector::Error as ConnectorError;

/// Records metrics for one pool.
#[derive(Debug, Clone, Default)]
pub(super) struct PoolMetrics {
    #[cfg(feature = "metrics")]
    name: Option<std::sync::Arc<str>>,
}

#[cfg(feature = "metrics")]
impl PoolMetrics {
    pub(super) fn new(config: &ConnectionManagerConfig) -> Self {
        Self {
            name: config.name.as_deref().map(Into::into),
        }
    }

    /// The `pool` label, or `None` if this pool should not emit metrics.
    fn label(&self) -> Option<::metrics::SharedString> {
        match &self.name {
            Some(name) => Some(name.clone().into()),
            None => crate::metrics::unnamed_pools()
                .then(|| ::metrics::SharedString::const_str(crate::metrics::UNNAMED_POOL)),
        }
    }

    fn checkout(&self, result: &'static str, elapsed: Duration) {
        if let Some(pool) = self.label() {
            ::metrics::counter!(crate::metrics::POOL_CHECKOUTS, "pool" => pool.clone(), "result" => result)
                .increment(1);
            ::metrics::histogram!(crate::metrics::POOL_CHECKOUT_SECONDS, "pool" => pool, "result" => result)
                .record(elapsed.as_secs_f64());
        }
    }

    fn connect(&self, outcome: &'static str) {
        if let Some(pool) = self.label() {
            ::metrics::counter!(crate::metrics::POOL_CONNECTS, "pool" => pool, "outcome" => outcome)
                .increment(1);
        }
    }

    fn connect_phase(&self, phase: &'static str, elapsed: Duration) {
        if let Some(pool) = self.label() {
            ::metrics::histogram!(crate::metrics::POOL_CONNECT_SECONDS, "pool" => pool, "phase" => phase)
                .record(elapsed.as_secs_f64());
        }
    }

    /// Count idle connections which were dropped by the pool.
    pub(super) fn discarded(&self, reason: &'static str, count: usize) {
        if count == 0 {
            return;
        }
        if let Some(pool) = self.label() {
            ::metrics::counter!(crate::metrics::POOL_DISCARDED, "pool" => pool, "reason" => reason)
                .increment(count as u64);
        }
    }

    /// Count a connection as idle until the guard is dropped.
    pub(super) fn idle(&self) -> IdleGuard {
        let gauge = self
            .label()
            .map(|pool| ::metrics::gauge!(crate::metrics::POOL_IDLE_CONNECTIONS, "pool" => pool));
        if let Some(gauge) = &gauge {
            gauge.increment(1.0);
        }
        IdleGuard { gauge }
    }
}

#[cfg(not(feature = "metrics"))]
impl PoolMetrics {
    pub(super) fn new(_: &ConnectionManagerConfig) -> Self {
        Self {}
    }

    fn checkout(&self, _: &'static str, _: Duration) {}

    fn connect(&self, _: &'static str) {}

    fn connect_phase(&self, _: &'static str, _: Duration) {}

    pub(super) fn discarded(&self, _: &'static str, _: usize) {}

    pub(super) fn idle(&self) -> IdleGuard {
        IdleGuard {}
    }
}

/// Counts a connection as idle until dropped.
///
/// It keeps the gauge it incremented, so that the same one is decremented even if the
/// recorder or the settings change in the meantime.
#[derive(Debug)]
pub(super) struct IdleGuard {
    #[cfg(feature = "metrics")]
    gauge: Option<::metrics::Gauge>,
}

#[cfg(feature = "metrics")]
impl Drop for IdleGuard {
    fn drop(&mut self) {
        if let Some(gauge) = &self.gauge {
            gauge.decrement(1.0);
        }
    }
}

/// Records how one checkout ends. Dropping it unfinished records a cancellation.
#[derive(Debug)]
pub(super) struct CheckoutTimer(Option<(PoolMetrics, Instant)>);

impl CheckoutTimer {
    pub(super) fn start(metrics: PoolMetrics) -> Self {
        Self(Some((metrics, Instant::now())))
    }

    /// A timer which records nothing.
    pub(super) fn disabled() -> Self {
        Self(None)
    }

    /// Record the result. Only the first call does anything.
    pub(super) fn finish(&mut self, result: &'static str) {
        if let Some((metrics, started)) = self.0.take() {
            metrics.checkout(result, started.elapsed());
        }
    }
}

impl Drop for CheckoutTimer {
    fn drop(&mut self) {
        self.finish("cancelled");
    }
}

/// Records one attempt to connect. Dropping it after it started, but before it
/// finished, records a cancellation.
#[derive(Debug)]
pub(super) struct ConnectTimer {
    metrics: Option<PoolMetrics>,
    /// When the current phase started, or `None` before the attempt starts.
    phase: Option<Instant>,
}

impl ConnectTimer {
    /// A timer for an attempt which has not started yet.
    pub(super) fn new(metrics: PoolMetrics) -> Self {
        Self {
            metrics: Some(metrics),
            phase: None,
        }
    }

    /// A timer which records nothing.
    pub(super) fn disabled() -> Self {
        Self {
            metrics: None,
            phase: None,
        }
    }

    /// Start the attempt, if it has not already started.
    pub(super) fn start(&mut self) {
        if self.metrics.is_some() {
            self.phase.get_or_insert_with(Instant::now);
        }
    }

    /// The transport has connected, and the protocol's handshake is starting.
    pub(super) fn handshake(&mut self) {
        self.end_phase("transport");
        self.start();
    }

    /// Record the result of the attempt.
    pub(super) fn finish<C, T, P>(&mut self, result: &Result<C, ConnectorError<T, P>>) {
        let outcome = match result {
            Ok(_) => {
                self.end_phase("handshake");
                "connected"
            }
            Err(ConnectorError::Connecting(_)) => "transport_error",
            Err(ConnectorError::Handshaking(_)) => "handshake_error",
            Err(ConnectorError::Unavailable) => "cancelled",
        };
        if let Some(metrics) = self.metrics.take() {
            metrics.connect(outcome);
        }
    }

    fn end_phase(&mut self, phase: &'static str) {
        if let (Some(metrics), Some(started)) = (&self.metrics, self.phase.take()) {
            metrics.connect_phase(phase, started.elapsed());
        }
    }
}

impl Drop for ConnectTimer {
    fn drop(&mut self) {
        if let (Some(metrics), Some(_)) = (&self.metrics, self.phase) {
            metrics.connect("cancelled");
        }
    }
}
