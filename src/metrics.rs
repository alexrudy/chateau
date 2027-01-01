//! Metrics emitted by chateau, through the [`metrics`](https://docs.rs/metrics) facade.
//!
//! Nothing is recorded until the application installs a recorder. Install it before
//! sending requests: anything which happens earlier is not counted.
//!
//! # Which pools emit metrics
//!
//! Each metric has a `pool` label, with the name from
//! [`PoolConfig::name`](crate::client::PoolConfig::name). Pools which share a name
//! are added together.
//!
//! Pools without a name emit nothing by default, because Cargo enables the `metrics`
//! feature for every crate in a program if any one of them asks for it. Call
//! [`set_unnamed_pools`] to include them, with the label `pool="unnamed"`.
//!
//! ```
//! use chateau::client::PoolConfig;
//!
//! // This pool is always measured.
//! let mut config = PoolConfig::default();
//! config.name = Some("upstream".into());
//!
//! // Measure every other pool in the program too.
//! chateau::metrics::set_unnamed_pools(true);
//! ```
//!
//! No label ever holds an address or host name. There can be any number of those, and a
//! recorder keeps every label value it has seen.

use std::sync::atomic::{AtomicBool, Ordering};

use ::metrics::{Unit, describe_counter, describe_gauge, describe_histogram};

/// Finished checkouts, each of which is one request asking the pool for a connection.
///
/// The label `result` is one of:
///
/// - `idle`: used a connection the pool was holding.
/// - `waited`: was given a connection by another request, either returned or shared.
/// - `connected`: made a new connection.
/// - `failed`: could not connect.
/// - `cancelled`: dropped before it had a connection, such as by a timeout.
pub const POOL_CHECKOUTS: &str = "chateau_pool_checkouts_total";

/// Time from asking the pool for a connection until the checkout finished.
///
/// Has the same `result` label as [`POOL_CHECKOUTS`].
pub const POOL_CHECKOUT_SECONDS: &str = "chateau_pool_checkout_seconds";

/// Finished attempts to make a new connection.
///
/// This includes attempts which continue in the background after their request was
/// given another connection. The label `outcome` is one of `connected`,
/// `transport_error`, `handshake_error` or `cancelled`.
pub const POOL_CONNECTS: &str = "chateau_pool_connects_total";

/// Time taken by each phase of connecting. Phases which fail are not recorded.
///
/// The label `phase` is `transport`, which includes any TLS handshake, or `handshake`
/// for the protocol's own handshake.
pub const POOL_CONNECT_SECONDS: &str = "chateau_pool_connect_seconds";

/// Connections held by the pool, ready to be given to a request.
///
/// A multiplexed connection is counted for as long as the pool can share it, even
/// while it is serving requests. Connections which have expired or been closed by the
/// peer are counted until the pool next looks for a connection to the same host, or
/// sweeps every host (see
/// [`PoolConfig::sweep_interval`](crate::client::PoolConfig::sweep_interval)).
pub const POOL_IDLE_CONNECTIONS: &str = "chateau_pool_idle_connections";

/// Idle connections which the pool dropped instead of giving them to a request.
///
/// The label `reason` is `expired` (idle for too long), `closed` (no longer open) or
/// `over_limit` (too many idle connections for the host).
pub const POOL_DISCARDED: &str = "chateau_pool_discarded_total";

/// The `pool` label for pools which have no name.
pub(crate) const UNNAMED_POOL: &str = "unnamed";

static UNNAMED_POOLS: AtomicBool = AtomicBool::new(false);

/// Set whether pools without a name emit metrics. They don't by default.
///
/// This applies to the whole program, including pools which already exist, so it
/// should be called by applications and not by libraries. A library can name its
/// own pools instead.
///
/// Call this before sending requests. Connections which were already idle when it is
/// turned on are missing from [`POOL_IDLE_CONNECTIONS`].
pub fn set_unnamed_pools(enabled: bool) {
    UNNAMED_POOLS.store(enabled, Ordering::Relaxed);
}

/// Whether pools without a name emit metrics. See [`set_unnamed_pools`].
pub fn unnamed_pools() -> bool {
    UNNAMED_POOLS.load(Ordering::Relaxed)
}

/// Register descriptions and units with the current recorder.
///
/// This is optional. Call it after installing the recorder.
pub fn describe() {
    describe_counter!(
        POOL_CHECKOUTS,
        "Requests for a connection from the pool, by result"
    );
    describe_histogram!(
        POOL_CHECKOUT_SECONDS,
        Unit::Seconds,
        "Time waiting for a connection from the pool"
    );
    describe_counter!(
        POOL_CONNECTS,
        "Attempts to make a new connection, by outcome"
    );
    describe_histogram!(
        POOL_CONNECT_SECONDS,
        Unit::Seconds,
        "Time taken by each phase of connecting"
    );
    describe_gauge!(
        POOL_IDLE_CONNECTIONS,
        "Connections held by the pool, ready to be given to a request"
    );
    describe_counter!(
        POOL_DISCARDED,
        "Idle connections dropped by the pool, by reason"
    );
}
