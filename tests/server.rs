//! Behavior of [`Server`] and [`GracefulShutdown`].
//!
//! Most tests poll the server and its connections by hand, so that each step
//! is deterministic and no test depends on timing.

#![cfg(feature = "server")]

use std::convert::Infallible;
use std::future::{Future, IntoFuture, Ready, ready};
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use chateau::rt::Executor;
use chateau::server::{Accept, Connection, Protocol, Server, ServerError};
use tokio::sync::{mpsc, oneshot};
use tokio::time::advance;
use tower::Service;

// ---------------------------------------------------------------------------
// Manual polling
// ---------------------------------------------------------------------------

#[derive(Default)]
struct WakeCount(AtomicUsize);

impl Wake for WakeCount {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// A future which is only polled when the test asks, and counts its wakeups.
struct Task<F: ?Sized> {
    future: Pin<Box<F>>,
    wakes: Arc<WakeCount>,
}

impl<F: Future> Task<F> {
    fn new(future: F) -> Self {
        Task {
            future: Box::pin(future),
            wakes: Default::default(),
        }
    }
}

impl<F: Future + ?Sized> Task<F> {
    fn poll(&mut self) -> Poll<F::Output> {
        let waker = Waker::from(self.wakes.clone());
        self.future.as_mut().poll(&mut Context::from_waker(&waker))
    }

    fn wakes(&self) -> usize {
        self.wakes.0.load(Ordering::SeqCst)
    }
}

type ConnectionTask = Task<dyn Future<Output = ()> + Send>;

/// An executor which holds on to connection futures so the test can drive them.
#[derive(Clone, Default)]
struct ManualExecutor(Arc<Mutex<Vec<ConnectionTask>>>);

impl ManualExecutor {
    fn tasks(&self) -> MutexGuard<'_, Vec<ConnectionTask>> {
        self.0.lock().unwrap()
    }

    /// The number of connection tasks which have not completed.
    fn running(&self) -> usize {
        self.tasks().len()
    }

    /// Poll every connection task once, discarding the ones which complete.
    fn run(&self) {
        self.tasks().retain_mut(|task| task.poll().is_pending());
    }
}

impl<F> Executor<F> for ManualExecutor
where
    F: Future<Output = ()> + Send + 'static,
{
    fn execute(&self, future: F) {
        self.tasks().push(Task {
            future: Box::pin(future),
            wakes: Default::default(),
        });
    }
}

// ---------------------------------------------------------------------------
// Connections
// ---------------------------------------------------------------------------

#[derive(Default)]
struct ConnectionState {
    /// The id of the service handed to the protocol along with this stream.
    served_by: Option<usize>,
    result: Option<io::Result<()>>,
    shutdowns: usize,
    finish_on_shutdown: bool,
    dropped: bool,
    waker: Option<Waker>,
}

/// The test's view of a single connection.
#[derive(Clone, Default)]
struct Handle(Arc<Mutex<ConnectionState>>);

impl Handle {
    fn state(&self) -> MutexGuard<'_, ConnectionState> {
        self.0.lock().unwrap()
    }

    fn complete(&self, result: io::Result<()>) {
        let waker = {
            let mut state = self.state();
            state.result = Some(result);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn finish(&self) {
        self.complete(Ok(()));
    }

    fn fail(&self) {
        self.complete(Err(io::Error::other("connection failed")));
    }

    fn finish_on_shutdown(&self) {
        self.state().finish_on_shutdown = true;
    }

    fn served_by(&self) -> Option<usize> {
        self.state().served_by
    }

    fn is_served(&self) -> bool {
        self.served_by().is_some()
    }

    fn shutdowns(&self) -> usize {
        self.state().shutdowns
    }

    fn is_dropped(&self) -> bool {
        self.state().dropped
    }
}

struct Stream {
    id: usize,
    handle: Handle,
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.handle.state().dropped = true;
    }
}

struct MockConnection(Stream);

impl Future for MockConnection {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.0.handle.state();
        match state.result.take() {
            Some(result) => Poll::Ready(result),
            None if state.finish_on_shutdown && state.shutdowns > 0 => Poll::Ready(Ok(())),
            None => {
                state.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

impl Connection for MockConnection {
    fn graceful_shutdown(self: Pin<&mut Self>) {
        self.0.handle.state().shutdowns += 1;
    }
}

struct MockProtocol;

impl Protocol<MockService, Stream, ()> for MockProtocol {
    type Response = ();
    type Error = io::Error;
    type Connection = MockConnection;

    fn serve_connection(&self, stream: Stream, service: MockService) -> MockConnection {
        stream.handle.state().served_by = Some(service.id);
        MockConnection(stream)
    }
}

// ---------------------------------------------------------------------------
// Acceptor
// ---------------------------------------------------------------------------

struct MockAcceptor(mpsc::UnboundedReceiver<io::Result<Stream>>);

impl Accept for MockAcceptor {
    type Connection = Stream;
    type Error = io::Error;

    fn poll_accept(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Stream, io::Error>> {
        match self.0.poll_recv(cx) {
            Poll::Ready(Some(result)) => Poll::Ready(result),
            Poll::Ready(None) | Poll::Pending => Poll::Pending,
        }
    }
}

/// Queues up connections for a [`MockAcceptor`].
struct Dialer {
    sender: mpsc::UnboundedSender<io::Result<Stream>>,
    next_id: AtomicUsize,
}

impl Dialer {
    fn connect(&self) -> Handle {
        let handle = Handle::default();
        let stream = Stream {
            id: self.next_id.fetch_add(1, Ordering::SeqCst),
            handle: handle.clone(),
        };
        assert!(self.sender.send(Ok(stream)).is_ok(), "acceptor is gone");
        handle
    }

    fn fail_accept(&self) {
        let error = io::Error::other("listener broke");
        assert!(self.sender.send(Err(error)).is_ok(), "acceptor is gone");
    }

    fn acceptor_dropped(&self) -> bool {
        self.sender.is_closed()
    }
}

fn acceptor() -> (Dialer, MockAcceptor) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let dialer = Dialer {
        sender,
        next_id: AtomicUsize::new(0),
    };
    (dialer, MockAcceptor(receiver))
}

// ---------------------------------------------------------------------------
// Make service
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MakeState {
    not_ready: bool,
    fail_ready: bool,
    hold_make: bool,
    fail_make: bool,
    ready_polls: usize,
    waker: Option<Waker>,
}

/// Controls the behavior of a [`MockMake`].
#[derive(Clone, Default)]
struct MakeControl(Arc<Mutex<MakeState>>);

impl MakeControl {
    fn state(&self) -> MutexGuard<'_, MakeState> {
        self.0.lock().unwrap()
    }

    fn update(&self, f: impl FnOnce(&mut MakeState)) {
        let waker = {
            let mut state = self.state();
            f(&mut state);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

struct MockService {
    id: usize,
}

impl Service<()> for MockService {
    type Response = ();
    type Error = Infallible;
    type Future = Ready<Result<(), Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: ()) -> Self::Future {
        ready(Ok(()))
    }
}

struct MockMake(MakeControl);

impl<'a> Service<&'a Stream> for MockMake {
    type Response = MockService;
    type Error = io::Error;
    type Future = MakeFuture;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut state = self.0.state();
        state.ready_polls += 1;
        if state.fail_ready {
            Poll::Ready(Err(io::Error::other("never ready")))
        } else if state.not_ready {
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }

    fn call(&mut self, stream: &'a Stream) -> MakeFuture {
        MakeFuture {
            id: stream.id,
            control: self.0.clone(),
        }
    }
}

struct MakeFuture {
    id: usize,
    control: MakeControl,
}

impl Future for MakeFuture {
    type Output = io::Result<MockService>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.control.state();
        if state.fail_make {
            Poll::Ready(Err(io::Error::other("cannot make service")))
        } else if state.hold_make {
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        } else {
            Poll::Ready(Ok(MockService { id: self.id }))
        }
    }
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

type MockServer<E = ManualExecutor> = Server<MockAcceptor, MockProtocol, MockMake, (), E>;

struct Harness {
    dialer: Dialer,
    make: MakeControl,
    executor: ManualExecutor,
}

fn server() -> (Harness, MockServer) {
    let (dialer, acceptor) = acceptor();
    let make = MakeControl::default();
    let executor = ManualExecutor::default();
    let server = Server::new(
        acceptor,
        MockProtocol,
        MockMake(make.clone()),
        executor.clone(),
    );
    let harness = Harness {
        dialer,
        make,
        executor,
    };
    (harness, server)
}

fn serving() -> (Harness, Task<impl Future<Output = Result<(), ServerError>>>) {
    let (harness, server) = server();
    (harness, Task::new(server.into_future()))
}

/// A shutdown signal. It is an `async` block, so it panics if it is polled
/// again after it completes.
fn signal() -> (
    oneshot::Sender<()>,
    impl Future<Output = ()> + Send + 'static,
) {
    let (tx, rx) = oneshot::channel();
    (tx, async move {
        rx.await.expect("shutdown trigger dropped");
    })
}

fn graceful() -> (
    Harness,
    oneshot::Sender<()>,
    Task<impl Future<Output = Result<(), ServerError>>>,
) {
    let (harness, server) = server();
    let (trigger, signal) = signal();
    let task = Task::new(server.with_graceful_shutdown(signal).into_future());
    (harness, trigger, task)
}

#[track_caller]
fn assert_ok(poll: Poll<Result<(), ServerError>>) {
    assert!(
        matches!(poll, Poll::Ready(Ok(()))),
        "expected Ready(Ok(())), got {poll:?}"
    );
}

#[track_caller]
fn assert_error(poll: Poll<Result<(), ServerError>>, message: &str) {
    match poll {
        Poll::Ready(Err(error)) => assert_eq!(error.to_string(), message),
        other => panic!("expected error {message:?}, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

#[test]
fn server_waits_for_connections() {
    let (h, mut server) = serving();

    assert!(server.poll().is_pending());
    assert_eq!(h.executor.running(), 0);
}

#[test]
fn server_accepts_all_queued_connections_in_one_poll() {
    let (h, mut server) = serving();
    let connections = [h.dialer.connect(), h.dialer.connect(), h.dialer.connect()];

    assert!(server.poll().is_pending());

    assert_eq!(h.executor.running(), 3);
    h.executor.run();
    for (id, connection) in connections.iter().enumerate() {
        // Each stream is served by the service which was made for it.
        assert_eq!(connection.served_by(), Some(id));
    }
}

#[test]
fn server_is_woken_by_a_new_connection() {
    let (h, mut server) = serving();
    assert!(server.poll().is_pending());
    assert_eq!(server.wakes(), 0);

    let connection = h.dialer.connect();
    assert_eq!(server.wakes(), 1);
    assert!(server.poll().is_pending());
    h.executor.run();
    assert!(connection.is_served());
}

#[test]
fn server_waits_for_make_service_to_be_ready_before_accepting() {
    let (h, mut server) = serving();
    h.make.update(|make| make.not_ready = true);
    let connection = h.dialer.connect();

    assert!(server.poll().is_pending());
    assert_eq!(h.executor.running(), 0);

    h.make.update(|make| make.not_ready = false);
    assert_eq!(server.wakes(), 1);
    assert!(server.poll().is_pending());
    h.executor.run();
    assert!(connection.is_served());
}

#[test]
fn server_checks_readiness_before_each_accept() {
    let (h, mut server) = serving();
    h.dialer.connect();
    h.dialer.connect();

    assert!(server.poll().is_pending());

    // Once for each connection, and once before waiting for a third.
    assert_eq!(h.make.state().ready_polls, 3);
}

#[test]
fn server_accepts_while_a_service_is_being_made() {
    let (h, mut server) = serving();
    h.make.update(|make| make.hold_make = true);
    let first = h.dialer.connect();
    let second = h.dialer.connect();

    assert!(server.poll().is_pending());
    assert_eq!(h.executor.running(), 2);
    h.executor.run();
    assert!(!first.is_served());

    h.make.update(|make| make.hold_make = false);
    h.executor.run();
    assert!(first.is_served());
    assert!(second.is_served());
}

#[test]
fn server_returns_accept_errors() {
    let (h, mut server) = serving();
    h.dialer.fail_accept();

    assert_error(server.poll(), "accept error: listener broke");
}

#[test]
fn server_returns_readiness_errors() {
    let (h, mut server) = serving();
    h.make.update(|make| make.fail_ready = true);

    assert_error(server.poll(), "make service: never ready");
}

#[test]
fn server_keeps_running_when_a_service_cannot_be_made() {
    let (h, mut server) = serving();
    h.make.update(|make| make.fail_make = true);
    let failing = h.dialer.connect();

    assert!(server.poll().is_pending());
    h.executor.run();
    assert_eq!(h.executor.running(), 0);
    assert!(!failing.is_served());
    assert!(failing.is_dropped());

    h.make.update(|make| make.fail_make = false);
    let next = h.dialer.connect();
    assert!(server.poll().is_pending());
    h.executor.run();
    assert!(next.is_served());
}

#[test]
fn server_keeps_running_when_a_connection_fails() {
    let (h, mut server) = serving();
    let failing = h.dialer.connect();
    assert!(server.poll().is_pending());

    failing.fail();
    h.executor.run();
    assert_eq!(h.executor.running(), 0);

    let next = h.dialer.connect();
    assert!(server.poll().is_pending());
    h.executor.run();
    assert!(next.is_served());
}

#[test]
fn dropping_the_server_closes_the_acceptor_but_not_connections() {
    let (h, mut server) = serving();
    let connection = h.dialer.connect();
    assert!(server.poll().is_pending());

    drop(server);
    h.executor.run();

    assert!(h.dialer.acceptor_dropped());
    assert_eq!(h.executor.running(), 1);
    assert_eq!(connection.shutdowns(), 0);
    assert!(!connection.is_dropped());
}

#[test]
fn builder_produces_a_working_server() {
    let (dialer, acceptor) = acceptor();
    let executor = ManualExecutor::default();
    let make = MakeControl::default();
    let server = Server::builder::<()>()
        .with_acceptor(acceptor)
        .with_protocol(MockProtocol)
        .with_make_service(())
        .map_service(|()| MockMake(make))
        .with_executor(executor.clone())
        .with_request::<()>();
    let mut server = Task::new(server.into_future());

    let connection = dialer.connect();
    assert!(server.poll().is_pending());
    executor.run();
    assert!(connection.is_served());
    assert_eq!(executor.running(), 1);
}

/// A protocol which accepts any service, to exercise `with_shared_service`.
struct AnyServiceProtocol;

impl<S> Protocol<S, Stream, ()> for AnyServiceProtocol {
    type Response = ();
    type Error = io::Error;
    type Connection = MockConnection;

    fn serve_connection(&self, stream: Stream, _: S) -> MockConnection {
        stream.handle.state().served_by = Some(stream.id);
        MockConnection(stream)
    }
}

#[tokio::test]
async fn builder_supports_a_shared_service_on_tokio() {
    let (dialer, acceptor) = acceptor();
    let server = Server::builder::<()>()
        .with_acceptor(acceptor)
        .with_protocol(AnyServiceProtocol)
        .with_shared_service(tower::service_fn(|()| ready(Ok::<_, Infallible>(()))))
        .with_tokio();
    let connection = dialer.connect();
    let server = tokio::spawn(server.into_future());

    tokio::task::yield_now().await;
    assert!(connection.is_served());

    server.abort();
}

#[test]
fn debug_output_names_the_type() {
    let (_h, server_value) = server();
    assert_eq!(format!("{server_value:?}"), "Server");

    let (_trigger, signal) = signal();
    let graceful = server_value.with_graceful_shutdown(signal);
    assert_eq!(format!("{graceful:?}"), "GracefulShutdown");
}

// ---------------------------------------------------------------------------
// GracefulShutdown: before the signal
// ---------------------------------------------------------------------------

#[test]
fn graceful_serves_connections_until_signalled() {
    let (h, _trigger, mut server) = graceful();
    let first = h.dialer.connect();
    let second = h.dialer.connect();

    assert!(server.poll().is_pending());
    h.executor.run();

    assert!(first.is_served());
    assert!(second.is_served());
    assert_eq!(h.executor.running(), 2);
    assert_eq!(first.shutdowns(), 0);
    assert_eq!(second.shutdowns(), 0);
}

#[test]
fn graceful_keeps_serving_after_all_connections_close() {
    let (h, _trigger, mut server) = graceful();
    let first = h.dialer.connect();
    assert!(server.poll().is_pending());

    first.finish();
    h.executor.run();
    assert_eq!(h.executor.running(), 0);
    assert!(server.poll().is_pending());

    let second = h.dialer.connect();
    assert!(server.poll().is_pending());
    h.executor.run();
    assert!(second.is_served());
}

#[test]
fn graceful_returns_accept_errors_without_waiting_for_connections() {
    let (h, _trigger, mut server) = graceful();
    h.dialer.connect();
    assert!(server.poll().is_pending());

    h.dialer.fail_accept();
    assert_error(server.poll(), "accept error: listener broke");
    assert_eq!(h.executor.running(), 1);
}

#[test]
fn graceful_returns_readiness_errors() {
    let (h, _trigger, mut server) = graceful();
    h.make.update(|make| make.fail_ready = true);

    assert_error(server.poll(), "make service: never ready");
}

#[test]
fn graceful_does_not_wait_for_a_service_which_could_not_be_made() {
    let (h, trigger, mut server) = graceful();
    h.make.update(|make| make.fail_make = true);
    let connection = h.dialer.connect();
    assert!(server.poll().is_pending());
    h.executor.run();
    assert!(connection.is_dropped());

    trigger.send(()).unwrap();
    assert_ok(server.poll());
}

#[test]
fn dropping_graceful_server_asks_connections_to_shut_down() {
    let (h, _trigger, mut server) = graceful();
    let connection = h.dialer.connect();
    assert!(server.poll().is_pending());
    h.executor.run();

    drop(server);
    h.executor.run();

    assert!(h.dialer.acceptor_dropped());
    assert_eq!(connection.shutdowns(), 1);
    // The connection still gets to finish on its own terms.
    assert_eq!(h.executor.running(), 1);
}

// ---------------------------------------------------------------------------
// GracefulShutdown: after the signal
// ---------------------------------------------------------------------------

#[test]
fn graceful_resolves_at_once_without_connections() {
    let (_h, trigger, mut server) = graceful();
    assert!(server.poll().is_pending());

    trigger.send(()).unwrap();
    assert_eq!(server.wakes(), 1);
    assert_ok(server.poll());
}

#[test]
fn graceful_accepts_nothing_if_signalled_before_first_poll() {
    let (h, trigger, mut server) = graceful();
    let connection = h.dialer.connect();
    trigger.send(()).unwrap();

    assert_ok(server.poll());
    assert!(!connection.is_served());
    assert_eq!(h.executor.running(), 0);
}

#[test]
fn graceful_waits_for_an_open_connection() {
    let (h, trigger, mut server) = graceful();
    let connection = h.dialer.connect();
    assert!(server.poll().is_pending());
    h.executor.run();

    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());
    h.executor.run();
    assert!(server.poll().is_pending());

    let wakes = server.wakes();
    connection.finish();
    h.executor.run();
    assert_eq!(server.wakes(), wakes + 1);
    assert_ok(server.poll());
}

#[test]
fn graceful_waits_for_every_connection() {
    let (h, trigger, mut server) = graceful();
    let connections = [h.dialer.connect(), h.dialer.connect(), h.dialer.connect()];
    assert!(server.poll().is_pending());
    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());

    // Finish out of order.
    for index in [1, 2] {
        connections[index].finish();
        h.executor.run();
        assert!(server.poll().is_pending());
    }

    connections[0].finish();
    h.executor.run();
    assert_ok(server.poll());
}

#[test]
fn graceful_asks_each_connection_to_shut_down_once() {
    let (h, trigger, mut server) = graceful();
    let first = h.dialer.connect();
    let second = h.dialer.connect();
    assert!(server.poll().is_pending());
    h.executor.run();

    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());
    // Every connection task is woken to hear about the shutdown.
    assert!(h.executor.tasks().iter().all(|task| task.wakes() > 0));

    for _ in 0..3 {
        h.executor.run();
        assert!(server.poll().is_pending());
    }

    assert_eq!(first.shutdowns(), 1);
    assert_eq!(second.shutdowns(), 1);
}

#[test]
fn graceful_shuts_down_a_connection_which_had_not_been_polled_yet() {
    let (h, trigger, mut server) = graceful();
    let connection = h.dialer.connect();
    connection.finish_on_shutdown();
    assert!(server.poll().is_pending());

    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());
    h.executor.run();

    assert_eq!(connection.shutdowns(), 1);
    assert_ok(server.poll());
}

#[test]
fn graceful_stops_accepting_once_signalled() {
    let (h, trigger, mut server) = graceful();
    let open = h.dialer.connect();
    assert!(server.poll().is_pending());

    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());

    let late = h.dialer.connect();
    assert!(server.poll().is_pending());
    assert!(!late.is_served());
    assert_eq!(h.executor.running(), 1);

    open.finish();
    h.executor.run();
    assert_ok(server.poll());
    // No task was ever spawned for the late connection.
    assert_eq!(h.executor.running(), 0);
    assert!(!late.is_served());
}

#[test]
fn graceful_ignores_accept_errors_once_signalled() {
    let (h, trigger, mut server) = graceful();
    let open = h.dialer.connect();
    assert!(server.poll().is_pending());
    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());

    h.dialer.fail_accept();
    assert!(server.poll().is_pending());

    open.finish();
    h.executor.run();
    assert_ok(server.poll());
}

#[test]
fn graceful_serves_a_connection_whose_service_is_still_being_made() {
    let (h, trigger, mut server) = graceful();
    h.make.update(|make| make.hold_make = true);
    let connection = h.dialer.connect();
    assert!(server.poll().is_pending());

    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());
    h.executor.run();
    assert!(!connection.is_served());
    let late = h.dialer.connect();
    assert!(server.poll().is_pending());
    assert_eq!(h.executor.running(), 1);

    // It is asked to shut down once it exists, but still gets to finish.
    h.make.update(|make| make.hold_make = false);
    h.executor.run();
    assert!(connection.is_served());
    assert_eq!(connection.shutdowns(), 1);
    assert!(server.poll().is_pending());

    connection.finish();
    h.executor.run();
    assert_ok(server.poll());
    assert!(!late.is_served());
}

#[test]
fn graceful_resolves_while_make_service_is_not_ready() {
    let (h, trigger, mut server) = graceful();
    h.make.update(|make| make.not_ready = true);
    assert!(server.poll().is_pending());

    trigger.send(()).unwrap();
    assert_ok(server.poll());
}

#[test]
fn graceful_does_not_wait_for_connections_which_already_closed() {
    let (h, trigger, mut server) = graceful();
    let connection = h.dialer.connect();
    assert!(server.poll().is_pending());
    connection.finish();
    h.executor.run();

    trigger.send(()).unwrap();
    assert_ok(server.poll());
}

#[test]
fn graceful_treats_a_failed_connection_as_closed() {
    let (h, trigger, mut server) = graceful();
    let connection = h.dialer.connect();
    assert!(server.poll().is_pending());
    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());

    connection.fail();
    h.executor.run();
    assert_ok(server.poll());
}

#[test]
fn graceful_treats_a_dropped_connection_task_as_closed() {
    let (h, trigger, mut server) = graceful();
    let connection = h.dialer.connect();
    assert!(server.poll().is_pending());
    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());

    // As happens when a task panics or is aborted.
    h.executor.tasks().clear();

    assert!(connection.is_dropped());
    assert_ok(server.poll());
}

#[tokio::test]
async fn graceful_shutdown_on_tokio_waits_for_open_connections() {
    let (dialer, acceptor) = acceptor();
    let (trigger, signal) = signal();
    let server = Server::builder::<()>()
        .with_acceptor(acceptor)
        .with_protocol(MockProtocol)
        .with_make_service(MockMake(MakeControl::default()))
        .with_tokio()
        .with_graceful_shutdown(signal);
    let connection = dialer.connect();
    let server = tokio::spawn(server.into_future());

    // The test runtime is single threaded, so yielding lets the server run.
    tokio::task::yield_now().await;
    assert!(connection.is_served());

    trigger.send(()).unwrap();
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert_eq!(connection.shutdowns(), 1);
    assert!(!server.is_finished());

    connection.finish();
    server.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// GracefulShutdown: timeout
//
// These run on a paused tokio clock, which only moves when a test advances it.
// ---------------------------------------------------------------------------

const TIMEOUT: Duration = Duration::from_secs(30);
const TICK: Duration = Duration::from_millis(1);
const LONG_TIME: Duration = Duration::from_secs(60 * 60);

fn graceful_with_timeout() -> (
    Harness,
    oneshot::Sender<()>,
    Task<impl Future<Output = Result<(), ServerError>>>,
) {
    let (harness, server) = server();
    let (trigger, signal) = signal();
    let task = Task::new(server.with_graceful_shutdown(signal).with_timeout(TIMEOUT));
    (harness, trigger, task)
}

/// The scenario from issue #110: a connection which never finishes.
#[tokio::test(start_paused = true)]
async fn graceful_timeout_cancels_connections_which_never_finish() {
    let (h, trigger, mut server) = graceful_with_timeout();
    let connections = [h.dialer.connect(), h.dialer.connect()];
    assert!(server.poll().is_pending());
    h.executor.run();

    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());
    h.executor.run();
    assert!(connections.iter().all(|c| c.shutdowns() == 1));

    let wakes = server.wakes();
    advance(TIMEOUT - TICK).await;
    assert_eq!(server.wakes(), wakes);
    assert!(server.poll().is_pending());

    advance(TICK * 2).await;
    assert_eq!(server.wakes(), wakes + 1);

    // The server does not resolve until the connections are gone.
    assert!(server.poll().is_pending());
    assert!(connections.iter().all(|c| !c.is_dropped()));

    h.executor.run();
    assert_eq!(h.executor.running(), 0);
    assert!(connections.iter().all(|c| c.is_dropped()));
    assert_error(server.poll(), "graceful shutdown timed out");
}

#[tokio::test(start_paused = true)]
async fn graceful_timeout_starts_at_the_signal() {
    let (h, trigger, mut server) = graceful_with_timeout();
    h.dialer.connect();
    assert!(server.poll().is_pending());

    // Time spent serving does not count against the timeout.
    advance(LONG_TIME).await;
    assert!(server.poll().is_pending());

    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());

    advance(TIMEOUT - TICK).await;
    assert!(server.poll().is_pending());

    advance(TICK * 2).await;
    assert!(server.poll().is_pending());
    h.executor.run();
    assert_error(server.poll(), "graceful shutdown timed out");
}

#[tokio::test(start_paused = true)]
async fn graceful_timeout_does_not_delay_a_clean_shutdown() {
    let (h, trigger, mut server) = graceful_with_timeout();
    let connection = h.dialer.connect();
    assert!(server.poll().is_pending());
    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());

    // The clock has not moved, so only the connection closing can resolve this.
    connection.finish();
    h.executor.run();
    assert_ok(server.poll());
}

#[tokio::test(start_paused = true)]
async fn graceful_timeout_covers_a_service_which_is_never_made() {
    let (h, trigger, mut server) = graceful_with_timeout();
    h.make.update(|make| make.hold_make = true);
    let connection = h.dialer.connect();
    assert!(server.poll().is_pending());
    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());

    advance(TIMEOUT + TICK).await;
    assert!(server.poll().is_pending());
    h.executor.run();
    assert_error(server.poll(), "graceful shutdown timed out");
    assert!(!connection.is_served());
    assert!(connection.is_dropped());
}

#[tokio::test(start_paused = true)]
async fn dropping_graceful_server_with_a_timeout_does_not_cancel_connections() {
    let (h, trigger, mut server) = graceful_with_timeout();
    let connection = h.dialer.connect();
    assert!(server.poll().is_pending());
    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());

    drop(server);
    advance(LONG_TIME).await;
    h.executor.run();

    assert_eq!(h.executor.running(), 1);
    assert!(!connection.is_dropped());
}

#[tokio::test(start_paused = true)]
async fn graceful_without_a_timeout_waits_indefinitely() {
    let (h, trigger, mut server) = graceful();
    h.dialer.connect();
    assert!(server.poll().is_pending());
    trigger.send(()).unwrap();
    assert!(server.poll().is_pending());

    advance(LONG_TIME).await;
    assert!(server.poll().is_pending());
}
