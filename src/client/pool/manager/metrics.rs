//! Tests for the metrics which a pool emits.

use std::collections::BTreeMap;
use std::time::Duration;

use ::metrics::set_default_local_recorder;
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

use super::*;
use crate::client::conn::protocol::mock::{MockRequest, MockSender};
use crate::client::conn::stream::mock::MockStream;
use crate::client::conn::transport::mock::MockTransport;
use crate::metrics::*;

use super::leader_follower::unreusable_connection::{Exclusive, ExclusiveProtocol};

type Manager = ConnectionManager<MockSender, MockRequest>;

fn config(name: Option<&'static str>) -> ConnectionManagerConfig {
    ConnectionManagerConfig {
        name: name.map(Into::into),
        ..Default::default()
    }
}

/// Everything recorded since the last call, as `name{label,...}` to a number. Histograms
/// give their number of samples. Gauges give their change, as a snapshot resets them.
fn changes(snapshotter: &Snapshotter) -> BTreeMap<String, f64> {
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, _, _, value)| {
            let labels: Vec<_> = key.key().labels().map(|label| label.value()).collect();
            let value = match value {
                DebugValue::Counter(count) => count as f64,
                DebugValue::Gauge(value) => value.into_inner(),
                DebugValue::Histogram(samples) => samples.len() as f64,
            };
            (
                format!("{}{{{}}}", key.key().name(), labels.join(",")),
                value,
            )
        })
        .filter(|(_, value)| *value != 0.0)
        .collect()
}

fn expect<const N: usize>(entries: [(&str, &str, f64); N]) -> BTreeMap<String, f64> {
    entries
        .into_iter()
        .map(|(name, labels, value)| (format!("{name}{{{labels}}}"), value))
        .collect()
}

/// Connects to something which serves one request at a time, as HTTP/1.1 does.
fn exclusive() -> Connector<MockTransport, ExclusiveProtocol, MockRequest> {
    Connector::new(MockTransport::single(), ExclusiveProtocol, MockRequest)
}

/// Let connections which were dropped go back to the pool.
async fn settle() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn connects_then_reuses() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = set_default_local_recorder(&recorder);

    let manager = ConnectionManager::<Exclusive, _>::new(config(Some("a")));
    let conn = manager.checkout(exclusive()).await.unwrap();
    assert_eq!(
        changes(&snapshotter),
        expect([
            (POOL_CHECKOUTS, "a,connected", 1.0),
            (POOL_CHECKOUT_SECONDS, "a,connected", 1.0),
            (POOL_CONNECTS, "a,connected", 1.0),
            (POOL_CONNECT_SECONDS, "a,transport", 1.0),
            (POOL_CONNECT_SECONDS, "a,handshake", 1.0),
        ])
    );

    drop(conn);
    settle().await;
    assert_eq!(
        changes(&snapshotter),
        expect([(POOL_IDLE_CONNECTIONS, "a", 1.0)])
    );

    let _conn = manager.checkout(exclusive()).await.unwrap();
    assert_eq!(
        changes(&snapshotter),
        expect([
            (POOL_CHECKOUTS, "a,idle", 1.0),
            (POOL_CHECKOUT_SECONDS, "a,idle", 1.0),
            (POOL_IDLE_CONNECTIONS, "a", -1.0),
        ])
    );
}

#[tokio::test]
async fn dropping_the_pool_empties_the_gauge() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    let manager = Manager::new(config(Some("a")));
    {
        let _guard = set_default_local_recorder(&recorder);
        let _ = manager
            .checkout(MockTransport::reusable().connector(MockRequest))
            .await
            .unwrap();
    }
    assert_eq!(
        changes(&snapshotter).get(&format!("{POOL_IDLE_CONNECTIONS}{{a}}")),
        Some(&1.0)
    );

    // The gauge is the one which was incremented, even though the recorder is gone.
    drop(manager);
    assert_eq!(
        changes(&snapshotter),
        expect([(POOL_IDLE_CONNECTIONS, "a", -1.0)])
    );
}

#[tokio::test]
async fn recorder_installed_late_does_not_go_negative() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    let manager = Manager::new(config(Some("a")));
    let _ = manager
        .checkout(MockTransport::reusable().connector(MockRequest))
        .await
        .unwrap();

    let _guard = set_default_local_recorder(&recorder);
    drop(manager);
    assert_eq!(changes(&snapshotter), expect([]));
}

#[tokio::test]
async fn failures_and_cancellations() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = set_default_local_recorder(&recorder);

    let manager = Manager::new(config(Some("a")));
    manager
        .checkout(MockTransport::error().connector(MockRequest))
        .await
        .unwrap_err();
    assert_eq!(
        changes(&snapshotter),
        expect([
            (POOL_CHECKOUTS, "a,failed", 1.0),
            (POOL_CHECKOUT_SECONDS, "a,failed", 1.0),
            (POOL_CONNECTS, "a,transport_error", 1.0),
        ])
    );

    let manager = Manager::new(ConnectionManagerConfig {
        continue_after_preemption: false,
        ..config(Some("a"))
    });
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let mut checkout =
        Box::pin(manager.checkout(MockTransport::channel(rx).connector(MockRequest)));
    assert!(futures::poll!(&mut checkout).is_pending());
    drop(checkout);
    assert_eq!(
        changes(&snapshotter),
        expect([
            (POOL_CHECKOUTS, "a,cancelled", 1.0),
            (POOL_CHECKOUT_SECONDS, "a,cancelled", 1.0),
            (POOL_CONNECTS, "a,cancelled", 1.0),
        ])
    );
}

#[tokio::test]
async fn attempt_outlives_its_checkout() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = set_default_local_recorder(&recorder);

    let manager = Manager::new(config(Some("a")));
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut checkout =
        Box::pin(manager.checkout(MockTransport::channel(rx).connector(MockRequest)));
    assert!(futures::poll!(&mut checkout).is_pending());
    drop(checkout);
    assert_eq!(
        changes(&snapshotter),
        expect([
            (POOL_CHECKOUTS, "a,cancelled", 1.0),
            (POOL_CHECKOUT_SECONDS, "a,cancelled", 1.0),
        ])
    );

    assert!(tx.send(MockStream::reusable()).is_ok());
    settle().await;
    assert_eq!(
        changes(&snapshotter),
        expect([
            (POOL_CONNECTS, "a,connected", 1.0),
            (POOL_CONNECT_SECONDS, "a,transport", 1.0),
            (POOL_CONNECT_SECONDS, "a,handshake", 1.0),
            (POOL_IDLE_CONNECTIONS, "a", 1.0),
        ])
    );
}

#[tokio::test]
async fn waiting_for_a_shared_connection() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = set_default_local_recorder(&recorder);

    let manager = Manager::new(config(Some("a")));
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut leader = Box::pin(manager.checkout(MockTransport::channel(rx).connector(MockRequest)));
    let mut follower = Box::pin(manager.checkout(MockTransport::reusable().connector(MockRequest)));
    assert!(futures::poll!(&mut leader).is_pending());
    assert!(futures::poll!(&mut follower).is_pending());
    assert!(tx.send(MockStream::reusable()).is_ok());
    leader.await.unwrap();
    follower.await.unwrap();

    let changes = changes(&snapshotter);
    let get = |name: &str, labels: &str| changes.get(&format!("{name}{{{labels}}}")).copied();
    assert_eq!(get(POOL_CHECKOUTS, "a,connected"), Some(1.0));
    assert_eq!(get(POOL_CHECKOUTS, "a,waited"), Some(1.0));
    // The follower never started its own attempt, so there is nothing to cancel.
    assert_eq!(get(POOL_CONNECTS, "a,connected"), Some(1.0));
    assert_eq!(get(POOL_CONNECTS, "a,cancelled"), None);
}

#[tokio::test]
async fn discards() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = set_default_local_recorder(&recorder);

    let discarded = |reason: &str| {
        changes(&snapshotter)
            .get(&format!("{POOL_DISCARDED}{{a,{reason}}}"))
            .copied()
    };

    // Two connections are returned, but there is only room for one.
    let manager = ConnectionManager::<Exclusive, _>::new(ConnectionManagerConfig {
        max_idle_per_host: 1,
        idle_timeout: Some(Duration::from_millis(1)),
        ..config(Some("a"))
    });
    let connect = || manager.checkout(exclusive());
    let first = connect().await.unwrap();
    let second = connect().await.unwrap();
    drop((first, second));
    settle().await;
    assert_eq!(discarded("over_limit"), Some(1.0));

    std::thread::sleep(Duration::from_millis(10));
    let _conn = connect().await.unwrap();
    assert_eq!(discarded("expired"), Some(1.0));

    let manager = Manager::new(config(Some("a")));
    let connect = || manager.checkout(MockTransport::reusable().connector(MockRequest));
    connect().await.unwrap().close();
    let _conn = connect().await.unwrap();
    assert_eq!(discarded("closed"), Some(1.0));
}

#[tokio::test]
async fn sweeping_counts_discards() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = set_default_local_recorder(&recorder);

    for (reason, idle_timeout) in [
        ("closed", None),
        ("expired", Some(Duration::from_millis(1))),
    ] {
        let mut manager = Manager::new(ConnectionManagerConfig {
            idle_timeout,
            ..config(Some("a"))
        });
        let conn = manager
            .checkout(MockTransport::reusable().connector(MockRequest))
            .await
            .unwrap();
        if reason == "closed" {
            conn.close();
        }
        drop(conn);
        std::thread::sleep(Duration::from_millis(10));
        changes(&snapshotter);

        assert!(manager.prune());
        assert_eq!(
            changes(&snapshotter),
            expect([
                (POOL_DISCARDED, &format!("a,{reason}"), 1.0),
                (POOL_IDLE_CONNECTIONS, "a", -1.0),
            ])
        );
    }
}

/// The only test which changes the setting, because it applies to the whole process.
#[tokio::test]
async fn unnamed_pools_are_opt_in() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = set_default_local_recorder(&recorder);

    let manager = Manager::new(config(None));
    let checkout = || manager.checkout(MockTransport::reusable().connector(MockRequest));

    checkout().await.unwrap();
    assert_eq!(changes(&snapshotter), expect([]));

    set_unnamed_pools(true);
    checkout().await.unwrap();
    set_unnamed_pools(false);
    assert_eq!(
        changes(&snapshotter),
        expect([
            (POOL_CHECKOUTS, "unnamed,idle", 1.0),
            (POOL_CHECKOUT_SECONDS, "unnamed,idle", 1.0),
            (POOL_IDLE_CONNECTIONS, "unnamed", 1.0),
        ])
    );
}
