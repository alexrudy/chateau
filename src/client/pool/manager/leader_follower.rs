//! Tests for leader/follower coordination between checkouts.
//!
//! When a checkout expects its connection to be multiplexed, it becomes the
//! "leader", and later checkouts become "followers" which wait for the
//! leader's connection instead of starting their own. These tests cover how
//! that role is claimed, shared, handed on and given up.
//!
//! Every connection attempt here is gated, so each test decides exactly when
//! (and whether) it succeeds, and can observe whether it was ever started.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::oneshot;

use super::*;
use crate::BoxFuture;
use crate::client::conn::protocol::Multiplexed;
use crate::client::conn::protocol::mock::{MockError, MockRequest, MockSender};
use crate::client::conn::stream::mock::{MockStream, StreamID};
use crate::client::conn::transport::mock::MockConnectionError;
use crate::client::pool::{Key, KeyError, Pool};

type Slot<T> = Arc<Mutex<Option<oneshot::Receiver<T>>>>;

/// A transport for a single connection attempt, which waits for its [`Gate`].
#[derive(Clone)]
struct TestTransport {
    stream: Slot<MockStream>,
    started: Arc<AtomicBool>,
}

impl tower::Service<&MockRequest> for TestTransport {
    type Response = MockStream;
    type Error = MockConnectionError;
    type Future = BoxFuture<'static, Result<MockStream, MockConnectionError>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: &MockRequest) -> Self::Future {
        self.started.store(true, Ordering::SeqCst);
        let stream = self.stream.lock().take().expect("connect called twice");
        Box::pin(async move { stream.await.map_err(|_| MockConnectionError) })
    }
}

/// A protocol whose handshake waits for its [`Gate`].
#[derive(Clone)]
struct TestProtocol {
    /// The answer given before connecting.
    multiplex: bool,
    handshake: Slot<()>,
}

impl tower::Service<MockStream> for TestProtocol {
    type Response = MockSender;
    type Error = MockError;
    type Future = BoxFuture<'static, Result<MockSender, MockError>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, stream: MockStream) -> Self::Future {
        let handshake = self
            .handshake
            .lock()
            .take()
            .expect("handshake called twice");
        Box::pin(async move {
            handshake.await.map_err(|_| MockError)?;
            let mut protocol = crate::client::conn::protocol::mock::MockProtocol::new(false);
            tower::Service::call(&mut protocol, stream).await
        })
    }
}

impl Multiplexed<MockStream> for TestProtocol {
    fn multiplex(&self) -> bool {
        self.multiplex
    }

    /// Decided by the connected stream, as ALPN would.
    fn multiplex_ready(&self, stream: &MockStream) -> bool {
        crate::client::pool::PoolableStream::can_share(stream)
    }
}

/// Controls the progress of one checkout's connection attempt.
struct Gate {
    stream: Option<oneshot::Sender<MockStream>>,
    handshake: Option<oneshot::Sender<()>>,
    started: Arc<AtomicBool>,
}

impl Gate {
    /// Whether this checkout ever dialed.
    fn started(&self) -> bool {
        self.started.load(Ordering::SeqCst)
    }

    /// Finish the transport connection, leaving the handshake pending.
    fn connect(&mut self, stream: MockStream) {
        let tx = self.stream.take().expect("transport already resolved");
        assert!(tx.send(stream).is_ok(), "connection attempt was dropped");
    }

    fn finish_handshake(&mut self) {
        let tx = self.handshake.take().expect("handshake already resolved");
        assert!(tx.send(()).is_ok(), "handshake was dropped");
    }

    /// Succeed with a connection which can be shared.
    fn succeed(&mut self) {
        self.connect(MockStream::reusable());
        self.finish_handshake();
    }

    fn fail_transport(&mut self) {
        drop(self.stream.take().expect("transport already resolved"));
    }

    fn fail_handshake(&mut self) {
        drop(self.handshake.take().expect("handshake already resolved"));
    }
}

fn connector(multiplex: bool) -> (Connector<TestTransport, TestProtocol, MockRequest>, Gate) {
    let (stream_tx, stream_rx) = oneshot::channel();
    let (handshake_tx, handshake_rx) = oneshot::channel();
    let started = Arc::new(AtomicBool::new(false));

    let transport = TestTransport {
        stream: Arc::new(Mutex::new(Some(stream_rx))),
        started: started.clone(),
    };
    let protocol = TestProtocol {
        multiplex,
        handshake: Arc::new(Mutex::new(Some(handshake_rx))),
    };
    let gate = Gate {
        stream: Some(stream_tx),
        handshake: Some(handshake_tx),
        started,
    };

    (Connector::new(transport, protocol, MockRequest), gate)
}

type TestManager = ConnectionManager<MockSender, MockRequest>;
type TestCheckout = Pin<Box<Checkout<TestTransport, TestProtocol, MockRequest>>>;
type Connected = Pooled<MockSender, MockRequest>;

fn config(continue_after_preemption: bool) -> ConnectionManagerConfig {
    ConnectionManagerConfig {
        continue_after_preemption,
        ..Default::default()
    }
}

/// A manager where dropping a checkout abandons its connection attempt.
fn manager() -> TestManager {
    ConnectionManager::new(config(false))
}

fn checkout(manager: &TestManager) -> (TestCheckout, Gate) {
    let (connector, gate) = connector(true);
    (Box::pin(manager.checkout(connector)), gate)
}

/// Create a checkout and poll it once, so it dials if it is going to.
async fn start(manager: &TestManager) -> (TestCheckout, Gate) {
    let (mut checkout, gate) = checkout(manager);
    assert_pending(&mut checkout).await;
    (checkout, gate)
}

async fn assert_pending(checkout: &mut TestCheckout) {
    assert!(
        futures::poll!(checkout).is_pending(),
        "checkout should still be waiting"
    );
}

/// Resolve a checkout, failing instead of hanging if it never completes.
async fn finish<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(1), future)
        .await
        .expect("checkout hung")
}

async fn connected(
    checkout: impl Future<Output = Result<Connected, impl std::fmt::Debug>>,
) -> Connected {
    finish(checkout).await.expect("checkout should connect")
}

/// A new checkout must queue behind the existing attempt without dialing.
async fn assert_new_checkout_follows(manager: &TestManager) {
    let (_checkout, gate) = start(manager).await;
    assert!(!gate.started(), "started a second, parallel connection");
}

/// A new checkout must dial for itself, because nobody else is.
async fn assert_new_checkout_leads(manager: &TestManager) {
    let (_checkout, gate) = start(manager).await;
    assert!(gate.started(), "waited on a connection nobody is making");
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

/// Claiming the leader role.
mod election {
    use super::*;

    #[tokio::test]
    async fn only_the_first_checkout_dials() {
        for continue_after_preemption in [false, true] {
            let manager = ConnectionManager::new(config(continue_after_preemption));
            let (_leader, leader_gate) = start(&manager).await;
            let (_a, a_gate) = start(&manager).await;
            let (_b, b_gate) = start(&manager).await;

            assert!(leader_gate.started());
            assert!(!a_gate.started());
            assert!(!b_gate.started());
        }
    }

    #[tokio::test]
    async fn non_multiplexed_checkouts_all_dial() {
        let manager = manager();
        let (a, a_gate) = connector(false);
        let (b, b_gate) = connector(false);
        let mut a = Box::pin(manager.checkout(a));
        let mut b = Box::pin(manager.checkout(b));
        assert_pending(&mut a).await;
        assert_pending(&mut b).await;

        assert!(a_gate.started());
        assert!(b_gate.started());
        assert!(manager.inner.lock().line.is_empty());
    }

    #[tokio::test]
    async fn idle_shared_connection_needs_no_leader() {
        let manager = manager();
        let (leader, mut gate) = start(&manager).await;
        gate.succeed();
        let first = connected(leader).await;

        let (next, next_gate) = checkout(&manager);
        let second = connected(next).await;

        assert_eq!(second.id(), first.id());
        assert!(!next_gate.started());
        assert!(manager.inner.lock().line.is_empty());
    }

    #[tokio::test]
    async fn each_pool_key_has_its_own_leader() {
        #[derive(Debug, PartialEq, Eq, Hash)]
        struct Host(&'static str);

        impl Key<MockRequest> for Host {
            fn build_key(_: &MockRequest) -> Result<Self, KeyError> {
                unreachable!("keys are passed in directly")
            }
        }

        let pool = Pool::<MockSender, MockRequest, Host>::new(config(false));
        let (a, a_gate) = connector(true);
        let (b, b_gate) = connector(true);
        let (c, c_gate) = connector(true);
        let mut a = Box::pin(pool.checkout(Host("one"), a));
        let mut b = Box::pin(pool.checkout(Host("two"), b));
        let mut c = Box::pin(pool.checkout(Host("one"), c));
        assert_pending(&mut a).await;
        assert_pending(&mut b).await;
        assert_pending(&mut c).await;

        assert!(a_gate.started());
        assert!(b_gate.started());
        assert!(!c_gate.started());
    }
}

/// The leader connects and shares the result.
mod success {
    use super::*;

    #[tokio::test]
    async fn every_follower_receives_the_leaders_connection() {
        let manager = manager();
        let (leader, mut gate) = start(&manager).await;
        let (a, a_gate) = start(&manager).await;
        // Never polled before the connection arrives.
        let (b, b_gate) = checkout(&manager);

        gate.succeed();
        let conn = connected(leader).await;

        assert_eq!(connected(a).await.id(), conn.id());
        assert_eq!(connected(b).await.id(), conn.id());
        assert!(!a_gate.started());
        assert!(!b_gate.started());

        let inner = manager.inner.lock();
        assert!(inner.line.is_empty());
        assert!(inner.waiting.is_empty());
    }

    #[tokio::test]
    async fn spawned_followers_are_woken() {
        let manager = manager();
        let (leader, mut gate) = start(&manager).await;
        let followers: Vec<_> = (0..3)
            .map(|_| {
                let (follower, _) = checkout(&manager);
                tokio::spawn(follower)
            })
            .collect();
        tokio::task::yield_now().await;

        gate.succeed();
        let conn = connected(leader).await;

        for follower in followers {
            let shared = finish(follower).await.unwrap().unwrap();
            assert_eq!(shared.id(), conn.id());
        }
    }

    #[tokio::test]
    async fn checkouts_during_the_handshake_follow() {
        let manager = manager();
        let (mut leader, mut gate) = start(&manager).await;
        gate.connect(MockStream::reusable());
        assert_pending(&mut leader).await;

        let (follower, follower_gate) = start(&manager).await;
        assert!(!follower_gate.started());

        gate.finish_handshake();
        let conn = connected(leader).await;
        assert_eq!(connected(follower).await.id(), conn.id());
    }

    /// The followers shouldn't have to wait for the handshake to learn that
    /// the connection can't be shared with them.
    #[tokio::test]
    async fn unshareable_stream_releases_all_followers_before_handshake_ends() {
        let manager = manager();
        let (mut leader, mut gate) = start(&manager).await;
        let (mut a, a_gate) = start(&manager).await;
        let (mut b, b_gate) = start(&manager).await;

        gate.connect(MockStream::single());
        assert_pending(&mut leader).await;
        assert_pending(&mut a).await;
        assert_pending(&mut b).await;

        assert!(a_gate.started());
        assert!(b_gate.started());
        assert!(manager.inner.lock().line.is_empty());
    }

    #[tokio::test]
    async fn connection_returned_to_the_pool_serves_leader_and_followers() {
        let manager = manager();
        let (leader, _gate) = start(&manager).await;
        let (follower, follower_gate) = start(&manager).await;

        let returned = MockSender::reusable();
        let id: StreamID = returned.id();
        {
            let mut inner = manager.inner.lock();
            let weak = inner.downgrade();
            inner.push(returned, &weak);
        }

        assert_eq!(connected(leader).await.id(), id);
        assert_eq!(connected(follower).await.id(), id);
        assert!(!follower_gate.started());
        assert!(manager.inner.lock().line.is_empty());
    }
}

/// A follower going away must not affect anyone else.
mod follower_dropped {
    use super::*;

    /// The reproduction from issue #101.
    #[tokio::test]
    async fn unpolled_follower_leaves_the_leaders_claim() {
        let manager = manager();
        let (_leader, _gate) = start(&manager).await;

        let (follower, _) = checkout(&manager);
        drop(follower);

        assert_new_checkout_follows(&manager).await;
    }

    #[tokio::test]
    async fn waiting_follower_leaves_the_leaders_claim() {
        for continue_after_preemption in [false, true] {
            let manager = ConnectionManager::new(config(continue_after_preemption));
            let (_leader, _gate) = start(&manager).await;

            let (follower, follower_gate) = start(&manager).await;
            drop(follower);

            assert!(!follower_gate.started());
            assert_new_checkout_follows(&manager).await;
        }
    }

    #[tokio::test]
    async fn dropping_every_follower_leaves_the_leaders_claim() {
        let manager = manager();
        let (leader, mut gate) = start(&manager).await;
        let (a, _) = start(&manager).await;
        let (b, _) = start(&manager).await;
        drop(a);
        drop(b);

        let (late, late_gate) = start(&manager).await;
        assert!(!late_gate.started());

        gate.succeed();
        let conn = connected(leader).await;
        assert_eq!(connected(late).await.id(), conn.id());
    }

    #[tokio::test]
    async fn follower_dropped_during_the_handshake_leaves_the_leaders_claim() {
        let manager = manager();
        let (mut leader, mut gate) = start(&manager).await;
        gate.connect(MockStream::reusable());
        assert_pending(&mut leader).await;

        let (follower, _) = start(&manager).await;
        drop(follower);

        assert_new_checkout_follows(&manager).await;
    }

    #[tokio::test]
    async fn completed_follower_leaves_a_later_leaders_claim() {
        let manager = manager();
        let (leader, mut gate) = start(&manager).await;
        let (mut follower, _) = start(&manager).await;
        gate.succeed();
        let conn = connected(leader).await;
        let _shared = connected(&mut follower).await;

        // The connection dies, so the next checkout leads a new attempt.
        conn.close();
        let (_new_leader, new_gate) = start(&manager).await;
        assert!(new_gate.started());

        drop(follower);
        assert_new_checkout_follows(&manager).await;
    }
}

/// The leader's attempt fails, so one follower takes over.
mod leader_failed {
    use super::*;

    #[tokio::test]
    async fn transport_error_promotes_only_the_oldest_follower() {
        let manager = manager();
        let (leader, mut gate) = start(&manager).await;
        let (mut a, a_gate) = start(&manager).await;
        let (mut b, b_gate) = start(&manager).await;

        gate.fail_transport();
        assert!(finish(leader).await.is_err());
        assert_pending(&mut a).await;
        assert_pending(&mut b).await;

        assert!(a_gate.started());
        assert!(!b_gate.started());
    }

    #[tokio::test]
    async fn handshake_error_promotes_only_the_oldest_follower() {
        let manager = manager();
        let (mut leader, mut gate) = start(&manager).await;
        let (mut a, a_gate) = start(&manager).await;
        let (mut b, b_gate) = start(&manager).await;
        gate.connect(MockStream::reusable());
        assert_pending(&mut leader).await;

        gate.fail_handshake();
        assert!(finish(leader).await.is_err());
        assert_pending(&mut a).await;
        assert_pending(&mut b).await;

        assert!(a_gate.started());
        assert!(!b_gate.started());
    }

    #[tokio::test]
    async fn promoted_follower_shares_with_the_rest() {
        let manager = manager();
        let (leader, mut gate) = start(&manager).await;
        let (mut a, mut a_gate) = start(&manager).await;
        let (b, b_gate) = start(&manager).await;

        gate.fail_transport();
        assert!(finish(leader).await.is_err());
        assert_pending(&mut a).await;
        a_gate.succeed();

        let conn = connected(a).await;
        assert_eq!(connected(b).await.id(), conn.id());
        assert!(!b_gate.started());
    }

    /// The promoted follower holds the claim now, so dropping the failed
    /// leader (which `await` does here) must not release it.
    #[tokio::test]
    async fn new_checkouts_follow_the_promoted_follower() {
        let manager = manager();
        let (leader, mut gate) = start(&manager).await;
        let (mut follower, _follower_gate) = start(&manager).await;

        gate.fail_transport();
        assert!(finish(leader).await.is_err());
        assert_pending(&mut follower).await;

        assert_new_checkout_follows(&manager).await;
    }

    #[tokio::test]
    async fn dropped_followers_are_skipped_when_promoting() {
        let manager = manager();
        let (leader, mut gate) = start(&manager).await;
        let (a, _) = start(&manager).await;
        let (mut b, b_gate) = start(&manager).await;
        drop(a);

        gate.fail_transport();
        assert!(finish(leader).await.is_err());
        assert_pending(&mut b).await;

        assert!(b_gate.started());
    }

    #[tokio::test]
    async fn failure_without_followers_gives_up_the_claim() {
        let manager = manager();
        let (leader, mut gate) = start(&manager).await;

        gate.fail_transport();
        assert!(finish(leader).await.is_err());

        assert!(manager.inner.lock().line.is_empty());
        assert_new_checkout_leads(&manager).await;
    }

    #[tokio::test]
    async fn claim_is_given_up_once_every_follower_has_failed() {
        let manager = manager();
        let mut queue = Vec::new();
        for _ in 0..4 {
            queue.push(start(&manager).await);
        }

        let mut queue = queue.into_iter();
        let mut current = queue.next();
        while let Some((checkout, mut gate)) = current {
            gate.fail_transport();
            assert!(finish(checkout).await.is_err());

            current = queue.next();
            if let Some((next, next_gate)) = current.as_mut() {
                assert_pending(next).await;
                assert!(next_gate.started());
            }
        }

        assert!(manager.inner.lock().line.is_empty());
        assert_new_checkout_leads(&manager).await;
    }
}

/// The leader is dropped before its attempt finishes.
mod leader_dropped {
    use super::*;

    #[tokio::test]
    async fn promotes_only_the_oldest_follower() {
        let manager = manager();
        let (leader, _gate) = start(&manager).await;
        let (mut a, a_gate) = start(&manager).await;
        let (mut b, b_gate) = start(&manager).await;

        drop(leader);
        assert_pending(&mut a).await;
        assert_pending(&mut b).await;

        assert!(a_gate.started());
        assert!(!b_gate.started());
        assert_new_checkout_follows(&manager).await;
    }

    #[tokio::test]
    async fn without_followers_gives_up_the_claim() {
        let manager = manager();
        let (leader, _gate) = start(&manager).await;

        drop(leader);

        assert_new_checkout_leads(&manager).await;
    }

    #[tokio::test]
    async fn dropping_the_promoted_follower_promotes_the_next() {
        let manager = manager();
        let (leader, _gate) = start(&manager).await;
        let (mut a, _a_gate) = start(&manager).await;
        let (mut b, b_gate) = start(&manager).await;

        drop(leader);
        assert_pending(&mut a).await;
        drop(a);
        assert_pending(&mut b).await;

        assert!(b_gate.started());
    }

    /// A follower can be released and then dropped before it is polled again,
    /// e.g. when its caller times out. The role still has to move on.
    #[tokio::test]
    async fn dropping_a_released_but_unpolled_follower_promotes_the_next() {
        let manager = manager();
        let (leader, _gate) = start(&manager).await;
        let (a, _a_gate) = start(&manager).await;
        let (mut b, b_gate) = start(&manager).await;

        drop(leader);
        drop(a);
        assert_pending(&mut b).await;

        assert!(b_gate.started(), "follower is stranded");
    }

    #[tokio::test]
    async fn background_attempt_still_serves_followers() {
        let manager = ConnectionManager::new(config(true));
        let (leader, mut gate) = start(&manager).await;
        let (follower, follower_gate) = start(&manager).await;

        drop(leader);
        assert_new_checkout_follows(&manager).await;
        gate.succeed();

        connected(follower).await;
        assert!(!follower_gate.started());
    }

    #[tokio::test]
    async fn failed_background_attempt_promotes_a_follower() {
        let manager = ConnectionManager::new(config(true));
        let (leader, mut gate) = start(&manager).await;
        let (follower, mut follower_gate) = start(&manager).await;

        drop(leader);
        gate.fail_transport();
        let follower = tokio::spawn(follower);
        wait_for("the follower to dial", || follower_gate.started()).await;

        follower_gate.succeed();
        finish(follower).await.unwrap().unwrap();
    }
}

/// A leader which has already finished has nothing left to give up.
mod leader_completed {
    use super::*;

    #[tokio::test]
    async fn dropping_it_leaves_a_later_leaders_claim() {
        let manager = manager();
        let (mut leader, mut gate) = start(&manager).await;
        gate.succeed();
        let conn = connected(&mut leader).await;

        conn.close();
        let (_new_leader, new_gate) = start(&manager).await;
        assert!(new_gate.started());

        drop(leader);
        assert_new_checkout_follows(&manager).await;
    }
}

/// A protocol which only learns that it can multiplex once connected, as with
/// ALPN, so its checkout claims the leader role during the handshake.
mod late_claim {
    use super::*;

    async fn handshaking(manager: &TestManager) -> (TestCheckout, Gate) {
        let (connector, mut gate) = connector(false);
        let mut checkout = Box::pin(manager.checkout(connector));
        assert_pending(&mut checkout).await;
        gate.connect(MockStream::reusable());
        assert_pending(&mut checkout).await;
        (checkout, gate)
    }

    #[tokio::test]
    async fn later_checkouts_follow_and_share() {
        let manager = manager();
        let (leader, mut gate) = handshaking(&manager).await;
        let (follower, follower_gate) = start(&manager).await;

        gate.finish_handshake();
        let conn = connected(leader).await;

        assert_eq!(connected(follower).await.id(), conn.id());
        assert!(!follower_gate.started());
    }

    #[tokio::test]
    async fn dropping_it_gives_up_the_claim() {
        let manager = manager();
        let (leader, _gate) = handshaking(&manager).await;

        drop(leader);

        assert_new_checkout_leads(&manager).await;
    }

    #[tokio::test]
    async fn dropping_it_promotes_a_follower() {
        let manager = manager();
        let (leader, _gate) = handshaking(&manager).await;
        let (mut follower, follower_gate) = start(&manager).await;

        drop(leader);
        assert_pending(&mut follower).await;

        assert!(follower_gate.started());
    }

    #[tokio::test]
    async fn handshake_error_promotes_a_follower() {
        let manager = manager();
        let (leader, mut gate) = handshaking(&manager).await;
        let (mut follower, follower_gate) = start(&manager).await;

        gate.fail_handshake();
        assert!(finish(leader).await.is_err());
        assert_pending(&mut follower).await;

        assert!(follower_gate.started());
    }
}

/// When the connection can't be shared, everyone in line is released at once.
/// None of them holds a claim afterwards.
mod everyone_released {
    use super::*;

    #[tokio::test]
    async fn dropping_one_does_not_disturb_a_later_leader() {
        for poll_before_drop in [false, true] {
            let manager = manager();
            let (mut leader, mut gate) = start(&manager).await;
            let (mut released, _released_gate) = start(&manager).await;
            gate.connect(MockStream::single());
            assert_pending(&mut leader).await;
            if poll_before_drop {
                assert_pending(&mut released).await;
            }

            let (new_leader, _new_gate) = start(&manager).await;
            let (mut follower, follower_gate) = start(&manager).await;

            drop(released);
            assert_pending(&mut follower).await;
            assert!(!follower_gate.started());
            assert_new_checkout_follows(&manager).await;
            drop(new_leader);
        }
    }
}

/// A leader whose connection turns out to have nothing to push to the pool.
pub(super) mod unreusable_connection {
    use super::*;
    use crate::client::conn::Connection;
    use crate::client::conn::protocol::mock::{MockProtocolError, MockResponse};

    pub(in crate::client::pool::manager) struct Exclusive(MockSender);

    impl Connection<MockRequest> for Exclusive {
        type Response = MockResponse;
        type Error = MockProtocolError;
        type Future = std::future::Ready<Result<MockResponse, MockProtocolError>>;

        fn send_request(&mut self, request: MockRequest) -> Self::Future {
            self.0.send_request(request)
        }

        fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.0.poll_ready(cx)
        }
    }

    impl PoolableConnection<MockRequest> for Exclusive {
        fn is_open(&self) -> bool {
            self.0.is_open()
        }

        fn can_share(&self) -> bool {
            false
        }

        fn reuse(&mut self) -> Option<Self> {
            None
        }
    }

    #[derive(Clone)]
    pub(in crate::client::pool::manager) struct ExclusiveProtocol;

    impl tower::Service<MockStream> for ExclusiveProtocol {
        type Response = Exclusive;
        type Error = MockError;
        type Future = BoxFuture<'static, Result<Exclusive, MockError>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: MockStream) -> Self::Future {
            Box::pin(async { Ok(Exclusive(MockSender::single())) })
        }
    }

    /// Claims it will multiplex, so the checkout becomes the leader.
    impl Multiplexed<MockStream> for ExclusiveProtocol {
        fn multiplex(&self) -> bool {
            true
        }

        fn multiplex_ready(&self, _: &MockStream) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn successful_leader_gives_up_the_claim() {
        let manager = ConnectionManager::<Exclusive, MockRequest>::new(config(false));
        let transport = crate::client::conn::transport::mock::MockTransport::reusable();
        let leader = manager.checkout(Connector::new(transport, ExclusiveProtocol, MockRequest));

        assert!(finish(leader).await.is_ok());

        assert!(manager.inner.lock().line.is_empty());
    }

    #[tokio::test]
    async fn manager_is_in_use_until_its_connection_is_done() {
        let mut manager = ConnectionManager::<Exclusive, MockRequest>::new(config(false));
        let transport = crate::client::conn::transport::mock::MockTransport::single();
        let checkout = manager.checkout(Connector::new(transport, ExclusiveProtocol, MockRequest));
        let conn = finish(checkout).await.unwrap();

        assert!(manager.inner.lock().idle.is_empty());
        assert!(!manager.prune(), "the connection may still be returned");

        conn.0.close();
        drop(conn);
        // Dropping spawns a task which decides whether to return it.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(manager.prune());
    }
}

/// Interaction with `max_connecting_per_host`.
mod connecting_limit {
    use super::*;

    fn limited() -> TestManager {
        ConnectionManager::new(ConnectionManagerConfig {
            max_connecting_per_host: Some(1),
            ..config(false)
        })
    }

    #[tokio::test]
    async fn failed_leader_hands_its_permit_to_the_promoted_follower() {
        let manager = limited();
        let (leader, mut gate) = start(&manager).await;
        let (mut follower, follower_gate) = start(&manager).await;

        gate.fail_transport();
        assert!(finish(leader).await.is_err());
        assert_pending(&mut follower).await;

        assert!(follower_gate.started());
    }

    #[tokio::test]
    async fn dropped_leader_hands_its_permit_to_the_promoted_follower() {
        let manager = limited();
        let (leader, _gate) = start(&manager).await;
        let (mut follower, follower_gate) = start(&manager).await;

        drop(leader);
        assert_pending(&mut follower).await;

        assert!(follower_gate.started());
    }
}

/// Many followers on a multi-threaded runtime, half of them cancelled while
/// the leader connects.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_cancellation_keeps_one_attempt() {
    let manager = manager();
    let (leader, mut gate) = start(&manager).await;

    let mut kept = Vec::new();
    let mut cancelled = Vec::new();
    let mut gates = Vec::new();
    for i in 0..100 {
        let (follower, follower_gate) = checkout(&manager);
        gates.push(follower_gate);
        let task = tokio::spawn(follower);
        if i % 2 == 0 {
            kept.push(task);
        } else {
            cancelled.push(task);
        }
    }

    for task in cancelled {
        task.abort();
        let _ = finish(task).await;
    }
    assert_new_checkout_follows(&manager).await;

    gate.succeed();
    let conn = connected(leader).await;
    for task in kept {
        assert_eq!(finish(task).await.unwrap().unwrap().id(), conn.id());
    }
    assert!(gates.iter().all(|gate| !gate.started()));
}
