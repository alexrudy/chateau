//! Codec-basd clients which support multiplexed and pipelined protocols
//!
//! This protocol uses a [`Framed`] [sink][futures::Sink] and
//! [stream][futures::Stream] to implement the driver for
//! a [`tower::Service`]. Codecs can handle multiplexing or
//! not (i.e. be pipelined), and usually they can be driven
//! over any underlying IO system. HTTP/1 and HTTP/2 could both
//! be implemented as Codecs, though `hyper` does not take
//! this approach.
//!
//! # Integrating Codecs with [tower::Service]
//!
//! Codecs are a useful abstraction, but they don't necessarily fit
//! well with the conventional model for tower Servers and Clients.
//!
//! This module provides a [FramedProtocol] and [FramedConnection]
//! which cooperate with the other protocol and connection abstractions
//! in this library to build clients. The [FramedProtocol] can
//! be used with the client builder to create a tower-based Client
//! which appropriately sets up the protocol, and sends requests via
//! a transport on that protocol.
//!
//! # Multiplexing and tags
//!
//! The framed protocol here is designed for multiplexed protocols,
//! where responses can be recieved in any order, not necessarily
//! the order in which they were sent.
//!
//! As such, requests and responses must implement the [`Tagged`]
//! trait, and return an identifier that can be used to match a
//! request to a response.
//!
//! # Driving connections
//!
//! By default, connections only make progress processing requests and
//! responses when at least one response future is polled. No request is sent
//! until its response future is polled at least once. In cases where
//! this might not happen (e.g. fire-and-forget requests, or requests sent,
//! and then the task proceeds to do other work before polling for a response)
//! it is important to have some task which is polling for responses and driving
//! the connection forward. This can be done by getting a [ConnectionDriver]
//! via the [`driver`](FramedConnection::driver) method, and then spawning that driver onto a runtime.

use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::future::{Ready, ready};
use std::hash::Hash;
use std::io;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker, ready};

use futures::{Sink, SinkExt, Stream, StreamExt as _, task::AtomicWaker, task::noop_waker};
use parking_lot::{ArcMutexGuard, Mutex, MutexGuard, RawMutex};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::{Decoder, Encoder, Framed};
use tracing::{trace, warn};

use crate::client::conn::Connection;
use crate::client::pool::PoolableConnection;
use crate::info::HasConnectionInfo;

use super::{Multiplexed, Protocol};

/// A trait which represents the identifiers for multiplexed messages.
pub trait Tagged {
    /// The identifier type for a multiplexed message.
    type Tag: Eq + Clone + Debug + Hash;

    /// Returns the identifier type for a multiplexed message.
    fn tag(&self) -> Self::Tag;
}

/// Impl provided for tuples sent to addressed connections (like UDP)
impl<R, A> Tagged for (R, A)
where
    R: Tagged,
{
    type Tag = R::Tag;

    fn tag(&self) -> Self::Tag {
        self.0.tag()
    }
}

/// A protocol based on a framing codec
#[derive(Debug)]
pub struct FramedProtocol<C, Req, Res> {
    codec: C,
    messages: PhantomData<fn(Req) -> Res>,
}

impl<C, Req, Res> FramedProtocol<C, Req, Res> {
    /// Create a new framed protocol
    pub fn new(codec: C) -> Self {
        Self {
            codec,
            messages: PhantomData,
        }
    }
}

impl<C, Req, Res> Clone for FramedProtocol<C, Req, Res>
where
    C: Clone,
{
    fn clone(&self) -> Self {
        Self {
            codec: self.codec.clone(),
            messages: PhantomData,
        }
    }
}

impl<C, Req, Res, IO> Multiplexed<IO> for FramedProtocol<C, Req, Res> {
    fn multiplex(&self) -> bool {
        true
    }

    fn multiplex_ready(&self, _: &IO) -> bool {
        true
    }
}

impl<C, Req, Res, IO> tower::Service<IO> for FramedProtocol<C, Req, Res>
where
    C: Decoder<Item = Res> + Encoder<Req, Error = <C as Decoder>::Error> + Clone + Send + 'static,
    <C as Decoder>::Error: From<io::Error> + std::error::Error + Send + Sync + 'static,
    Res: Tagged,
    IO: HasConnectionInfo + AsyncRead + AsyncWrite + Send + 'static,
    Req: Tagged + Send + 'static,
    Res: Tagged<Tag = Req::Tag> + Send + 'static,
    Req::Tag: Send + 'static,
{
    type Error = <C as Decoder>::Error;
    type Response = FramedConnection<Framed<IO, C>, Req, Res>;
    type Future = Ready<Result<Self::Response, <C as Decoder>::Error>>;

    fn call(&mut self, request: IO) -> <Self as Protocol<IO, Req>>::Future {
        ready(Ok(FramedConnection::new(Framed::new(
            request,
            self.codec.clone(),
        ))))
    }

    fn poll_ready(
        &mut self,
        _: &mut Context<'_>,
    ) -> Poll<Result<(), <Self as Protocol<IO, Req>>::Error>> {
        Poll::Ready(Ok(()))
    }
}

/// A connection built on a codec and an IO type
pub struct FramedConnection<C, Req, Res>
where
    Res: Tagged,
{
    inner: Arc<InnerProtocol<C, Req, Res>>,
}

impl<C, Req, Res> Clone for FramedConnection<C, Req, Res>
where
    Res: Tagged,
{
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<C, Req, Res> fmt::Debug for FramedConnection<C, Req, Res>
where
    Res: Tagged,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FramedProtocol").finish()
    }
}

impl<C, Req, Res> FramedConnection<C, Req, Res>
where
    Res: Tagged,
{
    /// Create a new framed protocol
    pub fn new(codec: C) -> Self {
        Self {
            inner: Arc::new(InnerProtocol::new(codec)),
        }
    }

    /// Send a message, and return a response future representing the resposne to that message.
    ///
    /// The response future must be polled to make progress on the request.
    pub fn send(&self, message: Req) -> ResponseFuture<C, Req, Res>
    where
        Req: Tagged<Tag = Res::Tag>,
    {
        ResponseFuture::new(Arc::clone(&self.inner), message)
    }

    /// Get a connection driver which can be spawned to a background thread.
    ///
    /// The driver should be polled to make progress on the connection. If it is not polled,
    /// or it is dropped, the connection will resort to only making progress when a response
    /// future is polled. For unordered connections (e.g. UDP), this might result in a backlog of
    /// responses in response buffer.
    pub fn driver(&self) -> ConnectionDriver<C, Req, Res> {
        ConnectionDriver::new(Arc::clone(&self.inner))
    }
}

impl<C, Req, Res> Connection<Req> for FramedConnection<C, Req, Res>
where
    Req: Tagged + Send + 'static,
    Res: Tagged<Tag = Req::Tag> + Send + 'static,
    Req::Tag: Send + 'static,
    C: Sink<Req> + Stream<Item = Result<Res, C::Error>> + Send + 'static,
    C::Error: From<io::Error> + std::error::Error + Send + Sync + 'static,
{
    type Response = Res;
    type Error = C::Error;
    type Future = ResponseFuture<C, Req, Res>;

    fn send_request(&mut self, request: Req) -> Self::Future {
        ResponseFuture::new(Arc::clone(&self.inner), request)
    }

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }
}

// Framed, tagged connections are inherently multiplexed, and assumed
// open if the stream and sink are present.
impl<C, Req, Res> PoolableConnection<Req> for FramedConnection<C, Req, Res>
where
    Req: Tagged + Send + 'static,
    Res: Tagged<Tag = Req::Tag> + Send + 'static,
    Req::Tag: Send + 'static,
    C: Sink<Req> + Stream<Item = Result<Res, C::Error>> + Send + 'static,
    C::Error: From<io::Error> + std::error::Error + Send + Sync + 'static,
{
    fn is_open(&self) -> bool {
        !self.inner.closed.load(Ordering::Relaxed)
    }

    fn can_share(&self) -> bool {
        true
    }

    fn reuse(&mut self) -> Option<Self> {
        Some(self.clone())
    }
}

impl<C, Req, Res> tower::Service<Req> for FramedConnection<C, Req, Res>
where
    Req: Tagged,
    Res: Tagged<Tag = Req::Tag>,
    C: Sink<Req> + Stream<Item = Result<Res, C::Error>>,
    C::Error: From<io::Error>,
{
    type Response = Res;
    type Error = C::Error;
    type Future = ResponseFuture<C, Req, Res>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Req) -> Self::Future {
        trace!("Creating response future");
        ResponseFuture::new(Arc::clone(&self.inner), req)
    }
}

/// Future returned by FramedProtocol to represent waiting for a response.
///
/// This future must be used in some form to send the request and receive the response, even
/// if a connection driver is spawned in the background. This is a consequence of three things:
///
/// 1. Rust futures do not do work until they are polled.
/// 2. There is no internal queue to store messages. If you'd like to use a queue, consider
/// the appropriate tower middleware.
/// 3. Framed codecs must be polled to readiness to be ready to send a message. If the codec or underlying
/// connection is still doing work from a previous message, a new message cannot be sent.
///
/// There is a heap-allocated queue which holds wakers for pending requests, but wakers
/// are just a fat pointer, so the heap usage of this will not pile up, and the sending future retains control of the message
/// memory.
#[pin_project::pin_project(PinnedDrop)]
#[must_use = "futures do nothing unless polled"]
pub struct ResponseFuture<C, Req, Res>
where
    Req: Tagged,
    Res: Tagged<Tag = Req::Tag>,
{
    inner: Arc<InnerProtocol<C, Req, Res>>,
    tag: Req::Tag,
    message: Option<Req>,
}

impl<C, Req, Res> fmt::Debug for ResponseFuture<C, Req, Res>
where
    Req: Tagged,
    Res: Tagged<Tag = Req::Tag>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResponseFuture")
            .field("tag", &self.tag)
            .finish()
    }
}

impl<C, Req, Res> ResponseFuture<C, Req, Res>
where
    Req: Tagged,
    Res: Tagged<Tag = Req::Tag>,
{
    fn new(inner: Arc<InnerProtocol<C, Req, Res>>, message: Req) -> Self {
        Self {
            inner,
            tag: message.tag(),
            message: Some(message),
        }
    }
}

impl<C, Req, Res> ResponseFuture<C, Req, Res>
where
    Req: Tagged,
    Res: Tagged<Tag = Req::Tag>,
    C: Sink<Req> + Stream<Item = Result<Res, C::Error>>,
    C::Error: From<io::Error>,
{
    /// Drive this future long enough to enqueue the request.
    ///
    /// This async method will drive the future far enough such that the request is sent to the codec for processing.
    /// At this point, if a [`FramedConnection::driver`] is spawned on the runtime, it can take over driving the request-
    /// response cycle. Without doing this, the request will never be sent (since Rust futures do not do any work until polled).
    pub async fn enqueue(&mut self) -> Result<(), C::Error> {
        std::future::poll_fn(|cx| Pin::new(&self.inner).poll_send(cx, &mut self.message)).await?;
        Ok(())
    }

    /// Attempt to enqueue the request without yielding to the runtime.
    ///
    /// If this method returns Ok(false), then the message is *NOT* enqueued, and something must make progress
    /// polling the underlying codec before this message will be sent. See the [`FramedConnection::driver`]
    /// method for more info on driving the connection from another task.
    pub fn try_enqueue_request(&mut self) -> Result<bool, C::Error> {
        self.inner.try_send(&mut self.message)
    }

    /// Check if the request has already been sent to the codec for processing.
    pub fn is_request_enqueued(&self) -> bool {
        self.message.is_none()
    }
}

impl<C, Req, Res> Future for ResponseFuture<C, Req, Res>
where
    Req: Tagged,
    Res: Tagged<Tag = Req::Tag>,
    C: Sink<Req> + Stream<Item = Result<Res, C::Error>>,
    C::Error: From<io::Error>,
{
    type Output = Result<Res, C::Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let _span = tracing::trace_span!("response.poll", tag=?this.tag).entered();
        ready!(this.inner.poll_request(cx, this.message))?;
        this.inner.poll_response(cx, this.tag)
    }
}

#[pin_project::pinned_drop]
impl<C, Res, Req> PinnedDrop for ResponseFuture<C, Res, Req>
where
    Req: Tagged,
    Res: Tagged<Tag = Req::Tag>,
{
    fn drop(self: Pin<&mut Self>) {
        self.inner.inbox.remove(&self.tag);
    }
}

/// A driver just polls the connection in the background,
/// receiving messages, and notifying other response handles
/// when messages are received.
pub struct ConnectionDriver<C, Req, Res>
where
    Res: Tagged,
{
    inner: Arc<InnerProtocol<C, Req, Res>>,
}

impl<C, Req, Res> ConnectionDriver<C, Req, Res>
where
    Res: Tagged,
{
    fn new(protocol: Arc<InnerProtocol<C, Req, Res>>) -> Self {
        Self { inner: protocol }
    }
}

impl<C, Req, Res> fmt::Debug for ConnectionDriver<C, Req, Res>
where
    Res: Tagged,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionDriver").finish()
    }
}

impl<C, Req, Res> IntoFuture for ConnectionDriver<C, Req, Res>
where
    Res: Tagged + Unpin,
    Req: Tagged<Tag = Res::Tag>,
    Res::Tag: Unpin,
    C: Stream<Item = Result<Res, C::Error>> + Sink<Req>,
{
    type Output = Result<(), C::Error>;
    type IntoFuture = ConnectionDriverFuture<C, Req, Res>;

    fn into_future(self) -> Self::IntoFuture {
        ConnectionDriverFuture {
            inner: self.inner,
            codec: None,
        }
    }
}

/// Future returned to drive a connection in a thread.
#[pin_project::pin_project(PinnedDrop)]
pub struct ConnectionDriverFuture<C, Req, Res>
where
    Res: Tagged,
{
    inner: Arc<InnerProtocol<C, Req, Res>>,
    codec: Option<ArcMutexGuard<RawMutex, Pin<Box<C>>>>,
}

impl<C, Req, Res> fmt::Debug for ConnectionDriverFuture<C, Req, Res>
where
    Res: Tagged,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionDriverFuture").finish()
    }
}

#[pin_project::pinned_drop]
impl<C, Req, Res> PinnedDrop for ConnectionDriverFuture<C, Req, Res>
where
    Res: Tagged,
{
    fn drop(self: Pin<&mut Self>) {
        if let Some(waker) = self.inner.send_queue.try_recv() {
            // Wake up a queued sender to make progress.
            waker.wake();
        } else {
            // Wake one other task up to make progress.
            self.inner.inbox.wake_one();
        }
    }
}

impl<C, Req, Res> Future for ConnectionDriverFuture<C, Req, Res>
where
    Res: Tagged + Unpin,
    Req: Tagged<Tag = Res::Tag>,
    Res::Tag: Unpin,
    C: Stream<Item = Result<Res, C::Error>> + Sink<Req>,
{
    type Output = Result<(), C::Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _span = tracing::trace_span!("driver.poll").entered();

        let pc = self.as_mut().project();
        let codec = pc
            .codec
            .get_or_insert_with(|| pc.inner.codec.lock_arc())
            .as_mut();

        let out = ready!(pc.inner.poll_drive_connection(cx, codec));

        // Drop the lock after we've gotten a result.
        pc.codec.take();

        Poll::Ready(out)
    }
}

enum Inflight<M> {
    Pending(Waker),
    Response(M),
    Tombstone,
}

impl<M> Inflight<M> {
    fn is_pending(&self) -> bool {
        matches!(self, Self::Pending(_))
    }
}

/// Take the message out of a request slot which is known to be full.
///
/// `try_send` and `poll_send` only reach the point of sending after checking
/// (and asserting) that the caller still holds a message.
fn take_message<M>(item: &mut Option<M>) -> M {
    item.take().expect("message already sent")
}

struct PermitTx<'a, M> {
    channel: &'a SendQueue<M>,
}

impl<M> PermitTx<'_, M> {
    fn send(self, message: M, waker: Waker) {
        if let Some(mut inner) = self.channel.pending.try_lock() {
            *inner = Some((message, waker));
            self.channel.occupied.store(true, Ordering::Release);
        } else {
            panic!("SendQueue locked, but we hold a permit");
        }
    }
}

/// A claim on the message waiting in the [`SendQueue`] slot.
///
/// The message stays in the slot, and the slot stays marked as occupied, until
/// [`PermitRx::take`] is called. Dropping the permit without taking leaves the
/// message in place for the next reader, so no `Drop` implementation is needed.
struct PermitRx<'a, M> {
    pending: MutexGuard<'a, Option<(M, Waker)>>,
    occupied: &'a AtomicBool,
}

impl<M> PermitRx<'_, M> {
    fn take(mut self) -> (M, Waker) {
        let item = self
            .pending
            .take()
            .expect("pending item and occupied not synchronized");
        self.occupied.store(false, Ordering::Release);
        item
    }
}

struct SendQueue<M> {
    occupied: AtomicBool,
    notify: AtomicWaker,
    pending: Mutex<Option<(M, Waker)>>,
    tx: tokio::sync::mpsc::UnboundedSender<Waker>,
    rx: Mutex<tokio::sync::mpsc::UnboundedReceiver<Waker>>,
}

impl<M> SendQueue<M> {
    fn new() -> Self {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        Self {
            occupied: AtomicBool::new(false),
            notify: AtomicWaker::new(),
            pending: Mutex::new(None),
            tx,
            rx: Mutex::new(rx),
        }
    }

    /// Register the waker to be woken when the slot is free.
    fn wait(&self, cx: &Context<'_>) {
        // The receiver is owned by this queue, so the channel cannot be closed and
        // this send cannot fail.
        let _ = self.tx.send(cx.waker().clone());
    }

    fn try_recv(&self) -> Option<Waker> {
        self.rx.try_lock().and_then(|mut rx| rx.try_recv().ok())
    }

    fn try_reserve(&self) -> Option<PermitTx<'_, M>> {
        if !self.occupied.load(Ordering::Acquire) {
            return Some(PermitTx { channel: self });
        }
        None
    }

    fn poll_reserve(&self, cx: &mut Context<'_>) -> Poll<PermitTx<'_, M>> {
        if !self.occupied.load(Ordering::Acquire) {
            return Poll::Ready(PermitTx { channel: self });
        }

        self.wait(cx);
        Poll::Pending
    }

    fn poll_ready(&self, cx: &mut Context<'_>) -> Poll<()> {
        if !self.occupied.load(Ordering::Relaxed) {
            return Poll::Ready(());
        }

        self.wait(cx);
        Poll::Pending
    }

    fn poll_message<'q>(&'q self, cx: &mut Context<'_>) -> Poll<PermitRx<'q, M>> {
        if !self.occupied.load(Ordering::Relaxed) {
            self.notify.register(cx.waker());
            Poll::Pending
        } else if let Some(pending) = self.pending.try_lock() {
            debug_assert!(
                pending.is_some(),
                "pending item and occupied not synchronized"
            );
            Poll::Ready(PermitRx {
                pending,
                occupied: &self.occupied,
            })
        } else {
            unreachable!("pending item and ready not synchronized");
        }
    }
}

/// Tasks waiting to read from the connection.
///
/// The I/O only remembers the last waker it was polled with. Response futures
/// share the codec, so they poll it with a waker for this set, which wakes all
/// of them. That way a future which completes or is dropped can't take the only
/// wakeup with it.
#[derive(Default)]
struct ReadWaiters(Mutex<Vec<Waker>>);

impl ReadWaiters {
    fn register(&self, waker: &Waker) {
        let mut waiters = self.0.lock();
        if !waiters.iter().any(|waiter| waiter.will_wake(waker)) {
            waiters.push(waker.clone());
        }
    }
}

impl Wake for ReadWaiters {
    fn wake(self: Arc<Self>) {
        // Release the lock before waking, in case a waker polls immediately.
        let waiters = std::mem::take(&mut *self.0.lock());
        waiters.into_iter().for_each(Waker::wake);
    }
}

fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "Connection closed")
}

struct InnerProtocol<C, Req, Res>
where
    Res: Tagged,
{
    inbox: Inbox<Res>,
    readers: Arc<ReadWaiters>,
    send_queue: SendQueue<Req>,
    notify: AtomicWaker,
    codec: Arc<Mutex<Pin<Box<C>>>>,
    ready: AtomicBool,
    response: PhantomData<fn() -> Res>,
    closed: AtomicBool,
}

impl<C, Req, Res> InnerProtocol<C, Req, Res>
where
    Res: Tagged,
{
    /// Sets the closed flag and wakes all pending tasks.
    fn set_closed(&self) {
        self.closed.store(true, Ordering::Relaxed);
        Arc::clone(&self.readers).wake();
        self.inbox.wake_all();
    }
}

impl<C, Req, Res> InnerProtocol<C, Req, Res>
where
    Req: Tagged,
    Res: Tagged<Tag = Req::Tag>,
    C: Sink<Req> + Stream<Item = Result<Res, C::Error>>,
{
    fn poll_ready(&self, cx: &mut Context<'_>) -> Poll<Result<(), C::Error>> {
        if self.ready.load(Ordering::Relaxed) {
            trace!("poll ready already done");
            return Poll::Ready(Ok(()));
        };

        if let Some(mut codec) = self.codec.try_lock() {
            trace!("poll ready codec");
            if let Err(error) = ready!(codec.poll_ready_unpin(cx)) {
                return Poll::Ready(Err(error));
            }
            self.ready.store(true, Ordering::Relaxed);
            Poll::Ready(Ok(()))
        } else {
            trace!("poll ready queue");

            match self.send_queue.poll_ready(cx) {
                Poll::Pending => {
                    trace!("enqued waiter");
                    Poll::Pending
                }
                Poll::Ready(()) => {
                    trace!("send queue ready");
                    Poll::Ready(Ok(()))
                }
            }
        }
    }

    /// Attempt to send the message immediately, without polling or waiting.
    ///
    /// When a driver is driving this protocol elsewhere, this can be used to enque a message.
    fn try_send(&self, item: &mut Option<Req>) -> Result<bool, C::Error> {
        // fn try_send() accepts a &mut Option<Req> becaues we want this method to
        // conditionally take owndership of the request, only if it is able to start the send.
        //
        // Alternatively, this could be implemented via a permit process, or a new error type
        // which returns the underlying message. Since this is a private internal API, that isn't done.
        debug_assert!(item.is_some(), "Expected available request");
        if let Some(mut codec) = self.codec.try_lock() {
            if !self.ready.load(Ordering::Acquire) {
                return Ok(false);
            }

            let message = take_message(item);
            let tag = message.tag();
            trace!(?tag, "start message send");
            codec.start_send_unpin(message)?;
            self.ready.store(false, Ordering::Release);
            self.inbox.pending_response(tag, Waker::noop());

            if let Some(waker) = self.send_queue.try_recv() {
                // Notify another task which was waiting for the slot to send messages.
                trace!("wake next in queue");
                waker.wake();
            }

            Ok(true)
        } else {
            if let Some(permit) = self.send_queue.try_reserve() {
                let message = take_message(item);
                let waker = noop_waker();
                permit.send(message, waker);
                self.notify.wake();
                Ok(true)
            } else {
                Ok(false)
            }
        }
    }

    fn poll_send(
        &self,
        cx: &mut Context<'_>,
        item: &mut Option<Req>,
    ) -> Poll<Result<bool, C::Error>> {
        // fn poll_send() accepts a &mut Option<Req> becaues we want this method to
        // conditionally take owndership of the request, only if it is able to start the send.
        //
        // Alternatively, this could be implemented via a permit process, or a new error type
        // which returns the underlying message. Since this is a private internal API, that isn't done.
        debug_assert!(item.is_some(), "poll_send without message for queue?");
        if let Some(mut codec) = self.codec.try_lock() {
            trace!("codec unlocked, no driver");

            if !self.ready.load(Ordering::Acquire) {
                if let Err(error) = ready!(codec.poll_ready_unpin(cx)) {
                    return Poll::Ready(Err(error));
                }
            }

            let message = take_message(item);
            let tag = message.tag();
            trace!(?tag, "start message send");
            codec.start_send_unpin(message)?;
            self.ready.store(false, Ordering::Release);
            self.inbox.pending_response(tag, cx.waker());

            if let Some(waker) = self.send_queue.try_recv() {
                // Notify another task which was waiting for the slot to send messages.
                trace!("wake next in queue");
                waker.wake();
            }

            Poll::Ready(Ok(true))
        } else {
            trace!("codec locked, using queue");

            let permit = match self.send_queue.poll_reserve(cx) {
                Poll::Ready(permit) => permit,
                Poll::Pending => return Poll::Ready(Ok(false)),
            };
            permit.send(take_message(item), cx.waker().clone());

            self.notify.wake();
            Poll::Ready(Ok(false))
        }
    }

    fn poll_next(&self, cx: &mut Context<'_>) -> Poll<Option<Result<Res, C::Error>>> {
        if let Some(mut codec) = self.codec.try_lock() {
            (*codec).poll_next_unpin(cx)
        } else {
            Poll::Pending
        }
    }

    fn poll_flush(&self, cx: &mut Context<'_>) -> Poll<Result<(), C::Error>> {
        if let Some(mut codec) = self.codec.try_lock() {
            match (*codec).poll_flush_unpin(cx) {
                Poll::Ready(Ok(())) => Poll::Pending,
                Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
                Poll::Pending => Poll::Pending,
            }
        } else {
            Poll::Pending
        }
    }
}

impl<C, Req, Res> InnerProtocol<C, Req, Res>
where
    Req: Tagged,
    Res: Tagged<Tag = Req::Tag>,
    C: Sink<Req> + Stream<Item = Result<Res, C::Error>>,
    C::Error: From<io::Error>,
{
    fn poll_request(
        &self,
        cx: &mut Context<'_>,
        message: &mut Option<Req>,
    ) -> Poll<Result<(), C::Error>> {
        if message.is_some() {
            trace!("poll response send");
            if !ready!(self.poll_send(cx, message))? {
                trace!("poll send placed in queue");
                return Poll::Pending;
            }
        }
        Poll::Ready(Ok(()))
    }

    fn poll_response(&self, cx: &mut Context<'_>, tag: &Req::Tag) -> Poll<Result<Res, C::Error>> {
        // Register before polling, so a wakeup can't slip in between.
        self.readers.register(cx.waker());
        let shared = Waker::from(Arc::clone(&self.readers));
        let io_cx = &mut Context::from_waker(&shared);

        loop {
            trace!("poll response check inbox");
            if let Some(message) = self.inbox.check_inbox(tag, cx.waker()) {
                trace!("inbox has this message");
                return Poll::Ready(Ok(message));
            }

            if self.closed.load(Ordering::Relaxed) {
                return Poll::Ready(Err(closed().into()));
            }

            trace!("poll response recv");
            match self.poll_next(io_cx) {
                Poll::Ready(Some(Ok(message))) => {
                    let rx_tag = message.tag();
                    trace!(?rx_tag, "Received message");
                    self.inbox.recieve(message);
                }
                Poll::Ready(Some(Err(e))) => {
                    self.set_closed();
                    return Poll::Ready(Err(e));
                }
                Poll::Ready(None) => {
                    self.set_closed();
                    return Poll::Ready(Err(closed().into()));
                }
                Poll::Pending => break,
            }
        }

        trace!("flushing connection");

        match self.poll_flush(io_cx) {
            Poll::Ready(Ok(())) => Poll::Pending,
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<C, Req, Res> InnerProtocol<C, Req, Res>
where
    Req: Tagged,
    Res: Tagged<Tag = Req::Tag>,
    C: Sink<Req> + Stream<Item = Result<Res, C::Error>>,
{
    fn poll_drive_connection(
        &self,
        cx: &mut Context<'_>,
        mut codec: Pin<&mut C>,
    ) -> Poll<Result<(), C::Error>> {
        trace!("polling connection driver");
        loop {
            self.notify.register(cx.waker());

            // Check for messages to send first.
            trace!("checking send queue");
            if let Poll::Ready(permit) = self.send_queue.poll_message(cx) {
                if !self.ready.load(Ordering::Acquire) {
                    if let Err(error) = ready!(codec.poll_ready_unpin(cx)) {
                        return Poll::Ready(Err(error));
                    }
                }

                let (message, waker) = permit.take();
                let tag = message.tag();
                trace!(?tag, "sending pending message from slot");

                codec.start_send_unpin(message)?;
                self.inbox.pending_response(tag, &waker);
                self.ready.store(false, Ordering::Release);
                if let Some(waker) = self.send_queue.try_recv() {
                    // Notify another task which was waiting for the slot to send messages.
                    waker.wake();
                }
            } else {
                trace!("send queue empty");
                // If nothing needs to be sent right away, make progress on writes anyways.
                if let Err(error) = ready!(codec.poll_flush_unpin(cx)) {
                    return Poll::Ready(Err(error));
                }
            }

            trace!("checking recv stream");
            match codec.poll_next_unpin(cx) {
                Poll::Ready(Some(Ok(message))) => {
                    let tag = message.tag();
                    trace!(?tag, "Recieved message");
                    self.inbox.recieve(message);
                }
                Poll::Ready(Some(Err(error))) => {
                    trace!("Connection driver encountered stream error");
                    self.set_closed();
                    return Poll::Ready(Err(error));
                }
                Poll::Ready(None) => {
                    trace!("Finished polling connection driver, stream ended");
                    self.set_closed();
                    return Poll::Ready(Ok(()));
                }
                Poll::Pending => {
                    if let Err(error) = ready!(codec.poll_flush_unpin(cx)) {
                        return Poll::Ready(Err(error));
                    }
                    trace!("pending next recv");
                    return Poll::Pending;
                }
            }
        }
    }
}

impl<C, Req, Res> InnerProtocol<C, Req, Res>
where
    Res: Tagged,
{
    fn new(codec: C) -> Self {
        Self {
            inbox: Inbox::new(),
            readers: Default::default(),
            send_queue: SendQueue::new(),
            notify: AtomicWaker::new(),
            ready: AtomicBool::new(false),
            codec: Arc::new(Mutex::new(Box::pin(codec))),
            response: Default::default(),
            closed: AtomicBool::new(false),
        }
    }
}

struct Inbox<M>
where
    M: Tagged,
{
    items: Mutex<HashMap<M::Tag, Inflight<M>>>,
}

impl<M> Default for Inbox<M>
where
    M: Tagged,
{
    fn default() -> Self {
        Self {
            items: Mutex::new(HashMap::new()),
        }
    }
}

impl<M> Inbox<M>
where
    M: Tagged,
{
    fn new() -> Self {
        Self::default()
    }

    /// Called to mark a response as pending and update the waker held here.
    fn pending_response(&self, tag: M::Tag, waker: &Waker) {
        let mut inbox = self.items.lock();
        match inbox.get_mut(&tag) {
            Some(Inflight::Pending(pending)) => pending.clone_from(waker),
            Some(Inflight::Response(_)) => {
                // We shouldn't allow two identically tagged responses to fire anyways.
                panic!("Waker for response already received");
            }
            Some(target @ Inflight::Tombstone) => *target = Inflight::Pending(waker.clone()),
            None => {
                inbox.insert(tag, Inflight::Pending(waker.clone()));
            }
        }
    }

    /// Checks the inbox for a response with the given tag, returning it if found.
    fn check_inbox(&self, tag: &M::Tag, waker: &Waker) -> Option<M> {
        let mut inbox = self.items.lock();
        match inbox.get_mut(tag) {
            Some(inflight @ Inflight::Response(_)) => {
                let Inflight::Response(response) = std::mem::replace(inflight, Inflight::Tombstone)
                else {
                    panic!("inflight changed");
                };

                Some(response)
            }
            Some(Inflight::Pending(pending)) => {
                pending.clone_from(waker);
                None
            }
            _ => None,
        }
    }

    /// Wakes one pending task, if there is one.
    fn wake_one(&self) {
        let inbox = self.items.lock();
        if let Some(waker) = inbox.values().find_map(|inflight| match inflight {
            Inflight::Pending(waker) => Some(waker),
            Inflight::Response(_) => None,
            Inflight::Tombstone => None,
        }) {
            waker.wake_by_ref();
        }
    }

    /// Wakes all pending tasks
    fn wake_all(&self) {
        let inbox = self.items.lock();
        for inflight in inbox.values() {
            if let Inflight::Pending(waker) = inflight {
                waker.wake_by_ref();
            }
        }
    }

    fn remove(&self, tag: &M::Tag) {
        let mut inbox = self.items.lock();
        inbox.remove(tag);
    }

    fn recieve(&self, message: M) {
        let tag = message.tag();
        let mut inbox = self.items.lock();
        match inbox.get_mut(&tag) {
            Some(entry) => {
                if entry.is_pending() {
                    let Inflight::Pending(waker) =
                        std::mem::replace(entry, Inflight::Response(message))
                    else {
                        unreachable!("We just checked above");
                    };
                    trace!(?tag, "Message received, waking task");
                    waker.wake();
                }
            }
            None => {
                warn!(?tag, "Dropping unknown/unrequested message");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{Sink, Stream};
    use std::collections::VecDeque;
    use std::pin::Pin;
    use std::task::{Context, Poll, Wake, Waker};

    use static_assertions::assert_impl_all;

    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct TestTag(u32);

    #[derive(Debug, Clone)]
    struct TestRequest {
        id: u32,
        #[allow(dead_code)]
        data: String,
    }

    impl Tagged for TestRequest {
        type Tag = TestTag;
        fn tag(&self) -> Self::Tag {
            TestTag(self.id)
        }
    }

    #[derive(Debug, Clone)]
    struct TestResponse {
        id: u32,
        result: String,
    }

    impl Tagged for TestResponse {
        type Tag = TestTag;
        fn tag(&self) -> Self::Tag {
            TestTag(self.id)
        }
    }

    #[derive(Debug)]
    struct MockCodec {
        requests: VecDeque<TestRequest>,
        responses: VecDeque<Result<TestResponse, io::Error>>,
        ready: bool,
    }

    impl Clone for MockCodec {
        fn clone(&self) -> Self {
            Self {
                requests: VecDeque::new(),
                responses: VecDeque::new(),
                ready: self.ready,
            }
        }
    }

    impl MockCodec {
        fn new() -> Self {
            Self {
                requests: VecDeque::new(),
                responses: VecDeque::new(),
                ready: true,
            }
        }

        fn add_response(&mut self, response: TestResponse) {
            self.responses.push_back(Ok(response));
        }
    }

    impl Sink<TestRequest> for MockCodec {
        type Error = io::Error;

        fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            if self.ready {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }

        fn start_send(mut self: Pin<&mut Self>, item: TestRequest) -> Result<(), Self::Error> {
            self.requests.push_back(item);
            self.ready = false;
            Ok(())
        }

        fn poll_flush(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.ready = true;
            Poll::Ready(Ok(()))
        }

        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    impl Stream for MockCodec {
        type Item = Result<TestResponse, io::Error>;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if let Some(response) = self.responses.pop_front() {
                Poll::Ready(Some(response))
            } else {
                Poll::Pending
            }
        }
    }

    impl Unpin for MockCodec {}

    assert_impl_all!(TestTag: Eq, Clone, Debug, Hash);
    assert_impl_all!(TestRequest: Tagged);
    assert_impl_all!(TestResponse: Tagged);
    assert_impl_all!(FramedProtocol<MockCodec, TestRequest, TestResponse>: Send, Sync, Clone);

    #[test]
    fn test_tagged_trait() {
        let request = TestRequest {
            id: 42,
            data: "test".to_string(),
        };
        assert_eq!(request.tag(), TestTag(42));

        let response = TestResponse {
            id: 42,
            result: "success".to_string(),
        };
        assert_eq!(response.tag(), TestTag(42));
    }

    #[test]
    fn test_tagged_tuple() {
        let request = TestRequest {
            id: 1,
            data: "test".to_string(),
        };
        let addr = "127.0.0.1:8080";
        let tuple = (request.clone(), addr);

        assert_eq!(tuple.tag(), TestTag(1));
    }

    #[test]
    fn test_framed_protocol_new() {
        let codec = MockCodec::new();
        let protocol = FramedProtocol::<_, TestRequest, TestResponse>::new(codec);

        let debug_str = format!("{protocol:?}");
        assert!(debug_str.contains("FramedProtocol"));
    }

    #[test]
    fn test_framed_protocol_clone() {
        let codec = MockCodec::new();
        let protocol = FramedProtocol::<_, TestRequest, TestResponse>::new(codec);
        let cloned = protocol.clone();

        let debug1 = format!("{protocol:?}");
        let debug2 = format!("{cloned:?}");
        assert_eq!(debug1, debug2);
    }

    #[test]
    fn test_framed_connection_new() {
        let codec = MockCodec::new();
        let connection = FramedConnection::<_, TestRequest, TestResponse>::new(codec);

        let debug_str = format!("{connection:?}");
        assert!(debug_str.contains("FramedProtocol"));
    }

    #[test]
    fn test_framed_connection_clone() {
        let codec = MockCodec::new();
        let connection = FramedConnection::<_, TestRequest, TestResponse>::new(codec);
        let cloned = connection.clone();

        let debug1 = format!("{connection:?}");
        let debug2 = format!("{cloned:?}");
        assert_eq!(debug1, debug2);
    }

    #[test]
    fn test_response_future_debug() {
        let codec = MockCodec::new();
        let connection = FramedConnection::<_, TestRequest, TestResponse>::new(codec);

        let request = TestRequest {
            id: 1,
            data: "test".to_string(),
        };

        let future = connection.send(request);
        let debug_str = format!("{future:?}");

        assert!(debug_str.contains("ResponseFuture"));
        assert!(debug_str.contains("tag"));
    }

    #[test]
    fn test_connection_driver_debug() {
        let codec = MockCodec::new();
        let connection = FramedConnection::<_, TestRequest, TestResponse>::new(codec);

        let driver = connection.driver();
        let debug_str = format!("{driver:?}");

        assert!(debug_str.contains("ConnectionDriver"));
    }

    #[test]
    fn test_connection_driver_future_debug() {
        let codec = MockCodec::new();
        let connection = FramedConnection::<_, TestRequest, TestResponse>::new(codec);

        let driver = connection.driver();
        let future = driver.into_future();
        let debug_str = format!("{future:?}");

        assert!(debug_str.contains("ConnectionDriverFuture"));
    }

    #[test]
    fn test_inbox_operations() {
        let inbox: Inbox<TestResponse> = Inbox::new();
        let tag = TestTag(1);

        let waker = Waker::noop();
        inbox.pending_response(tag.clone(), waker);

        assert!(inbox.check_inbox(&tag, waker).is_none());

        let response = TestResponse {
            id: 1,
            result: "test".to_string(),
        };

        inbox.recieve(response.clone());

        let received = inbox.check_inbox(&tag, waker);
        assert!(received.is_some());
        assert_eq!(received.unwrap().result, "test");

        assert!(inbox.check_inbox(&tag, waker).is_none());
    }

    #[test]
    fn test_inbox_remove() {
        let inbox: Inbox<TestResponse> = Inbox::new();
        let tag = TestTag(1);

        let waker = Waker::noop();
        inbox.pending_response(tag.clone(), waker);

        inbox.remove(&tag);

        assert!(inbox.check_inbox(&tag, waker).is_none());
    }

    #[test]
    fn test_inbox_wake_one() {
        let inbox: Inbox<TestResponse> = Inbox::new();
        inbox.wake_one();
    }

    #[test]
    fn test_inflight_is_pending() {
        let waker = Waker::noop();
        let pending = Inflight::<TestResponse>::Pending(waker.clone());
        assert!(pending.is_pending());

        let response = TestResponse {
            id: 1,
            result: "test".to_string(),
        };
        let response_inflight = Inflight::Response(response);
        assert!(!response_inflight.is_pending());

        let tombstone = Inflight::<TestResponse>::Tombstone;
        assert!(!tombstone.is_pending());
    }

    #[test]
    fn test_response_future_enqueue_methods() {
        let codec = MockCodec::new();
        let connection = FramedConnection::<_, TestRequest, TestResponse>::new(codec);

        let request = TestRequest {
            id: 1,
            data: "test".to_string(),
        };

        let mut future = connection.send(request);

        assert!(!future.is_request_enqueued());

        let result = future.try_enqueue_request();
        assert!(result.is_ok());
    }

    #[test]
    fn test_driver_wait_for_message() {
        let codec = MockCodec::new();

        let waker = Waker::noop();
        let conn = FramedConnection::<_, TestRequest, TestResponse>::new(codec);
        let mut driver = std::pin::pin!(conn.driver().into_future());
        assert!(
            driver
                .as_mut()
                .poll(&mut Context::from_waker(waker))
                .is_pending()
        );
    }

    #[test]
    fn test_poll_response_out_of_order() {
        let connection = FramedConnection::<_, TestRequest, TestResponse>::new(MockCodec::new());
        let mut cx = Context::from_waker(Waker::noop());

        let mut future_a = connection.send(TestRequest {
            id: 1,
            data: "request A".to_string(),
        });
        let mut future_b = connection.send(TestRequest {
            id: 2,
            data: "request B".to_string(),
        });
        // The first poll of each future sends its request.
        assert!(Pin::new(&mut future_a).poll(&mut cx).is_pending());
        assert!(Pin::new(&mut future_b).poll(&mut cx).is_pending());

        // B is answered first, and A is the one to read that response.
        connection.inner.codec.lock().add_response(TestResponse {
            id: 2,
            result: "response B".to_string(),
        });
        assert!(Pin::new(&mut future_a).poll(&mut cx).is_pending());
        match Pin::new(&mut future_b).poll(&mut cx) {
            Poll::Ready(Ok(response)) => assert_eq!(response.result, "response B"),
            other => panic!("expected response B, got {other:?}"),
        }

        connection.inner.codec.lock().add_response(TestResponse {
            id: 1,
            result: "response A".to_string(),
        });
        match Pin::new(&mut future_a).poll(&mut cx) {
            Poll::Ready(Ok(response)) => assert_eq!(response.result, "response A"),
            other => panic!("expected response A, got {other:?}"),
        }
    }

    /// While a driver holds the codec, the connection is ready exactly when the
    /// send queue has room for another request.
    #[test]
    fn test_poll_ready_follows_send_queue_while_codec_is_held() {
        #[derive(Default)]
        struct WakeFlag(AtomicBool);

        impl Wake for WakeFlag {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let mut connection =
            FramedConnection::<_, TestRequest, TestResponse>::new(MockCodec::new());
        let flag = Arc::new(WakeFlag::default());
        let waker = Waker::from(Arc::clone(&flag));
        let mut cx = Context::from_waker(&waker);

        // Stands in for a driver holding the codec.
        let inner = Arc::clone(&connection.inner);
        let codec = inner.codec.lock();

        assert!(
            tower::Service::poll_ready(&mut connection, &mut cx).is_ready(),
            "should be ready while the send queue is empty"
        );

        let mut future = connection.send(TestRequest {
            id: 1,
            data: "test".to_string(),
        });
        assert!(future.try_enqueue_request().unwrap());
        assert!(
            tower::Service::poll_ready(&mut connection, &mut cx).is_pending(),
            "should not be ready while the send queue is full"
        );

        // The driver sends the queued request, which makes room for another.
        drop(codec);
        let mut driver = connection.driver().into_future();
        assert!(
            Pin::new(&mut driver)
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        assert!(flag.0.load(Ordering::SeqCst), "waiter was never woken");
        assert!(tower::Service::poll_ready(&mut connection, &mut cx).is_ready());
    }

    /// Reproductions for #97: without a driver, the IO only remembers the waker of
    /// the last response future which polled it.
    mod lost_wakeup {
        use super::*;
        use futures::channel::mpsc;
        use std::time::Duration;

        /// A codec which, like real IO, wakes only the most recent task to poll it.
        /// [`MockCodec`] never wakes anything, so it can't reproduce lost wakeups.
        pub(super) struct ChannelCodec(mpsc::UnboundedReceiver<Result<TestResponse, io::Error>>);

        impl Sink<TestRequest> for ChannelCodec {
            type Error = io::Error;

            fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn start_send(self: Pin<&mut Self>, _: TestRequest) -> io::Result<()> {
                Ok(())
            }

            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        impl Stream for ChannelCodec {
            type Item = Result<TestResponse, io::Error>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                self.0.poll_next_unpin(cx)
            }
        }

        pub(super) type Peer = mpsc::UnboundedSender<Result<TestResponse, io::Error>>;
        pub(super) type Connection = FramedConnection<ChannelCodec, TestRequest, TestResponse>;
        pub(super) type Response = ResponseFuture<ChannelCodec, TestRequest, TestResponse>;

        pub(super) fn connection() -> (Connection, Peer) {
            let (peer, rx) = mpsc::unbounded();
            (FramedConnection::new(ChannelCodec(rx)), peer)
        }

        pub(super) fn request(id: u32) -> TestRequest {
            TestRequest {
                id,
                data: "request".to_string(),
            }
        }

        pub(super) fn reply(peer: &Peer, id: u32) {
            peer.unbounded_send(Ok(TestResponse {
                id,
                result: "response".to_string(),
            }))
            .unwrap();
        }

        /// A response future which, like a task on an executor, is only polled
        /// again after it has been woken.
        pub(super) struct Task {
            future: Response,
            wake: Arc<WakeFlag>,
        }

        #[derive(Default)]
        struct WakeFlag(AtomicBool);

        impl Wake for WakeFlag {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        impl Task {
            /// Create the task and poll it once, which sends the request.
            pub(super) fn start(connection: &Connection, id: u32) -> Self {
                let mut task = Self {
                    future: connection.send(request(id)),
                    wake: Default::default(),
                };
                assert!(task.poll().is_pending());
                task
            }

            fn poll(&mut self) -> Poll<io::Result<TestResponse>> {
                let waker = Waker::from(Arc::clone(&self.wake));
                Pin::new(&mut self.future).poll(&mut Context::from_waker(&waker))
            }

            fn take_wake(&self) -> bool {
                self.wake.0.swap(false, Ordering::SeqCst)
            }

            /// Poll only if woken.
            pub(super) fn run_if_woken(&mut self) -> Poll<io::Result<TestResponse>> {
                if self.take_wake() {
                    self.poll()
                } else {
                    Poll::Pending
                }
            }
        }

        #[test]
        fn pending_request_is_woken_after_another_completes() {
            let (connection, peer) = connection();
            let mut first = Task::start(&connection, 1);
            // Replaces the first task's waker in the IO.
            let mut second = Task::start(&connection, 2);

            reply(&peer, 2);
            assert!(matches!(
                second.run_if_woken(),
                Poll::Ready(Ok(TestResponse { id: 2, .. }))
            ));
            drop(second);
            assert!(first.run_if_woken().is_pending());

            reply(&peer, 1);
            assert!(
                matches!(
                    first.run_if_woken(),
                    Poll::Ready(Ok(TestResponse { id: 1, .. }))
                ),
                "first request was never woken for its response"
            );
        }

        #[test]
        fn pending_request_is_woken_after_another_is_cancelled() {
            let (connection, peer) = connection();
            let mut first = Task::start(&connection, 1);
            let second = Task::start(&connection, 2);

            // The second request holds the IO's waker, and goes away without a response.
            drop(second);
            assert!(first.run_if_woken().is_pending());

            reply(&peer, 1);
            assert!(
                matches!(
                    first.run_if_woken(),
                    Poll::Ready(Ok(TestResponse { id: 1, .. }))
                ),
                "first request was never woken for its response"
            );
        }

        /// The reproduction from the issue, on a real executor.
        #[tokio::test]
        async fn spawned_requests_both_complete() {
            let (connection, peer) = connection();

            let first = tokio::spawn(connection.send(request(1)));
            tokio::task::yield_now().await;
            let second = tokio::spawn(connection.send(request(2)));
            tokio::task::yield_now().await;

            reply(&peer, 2);
            let response = tokio::time::timeout(Duration::from_secs(1), second)
                .await
                .expect("second request hung")
                .unwrap()
                .unwrap();
            assert_eq!(response.id, 2);

            reply(&peer, 1);
            let response = tokio::time::timeout(Duration::from_secs(1), first)
                .await
                .expect("first request hung")
                .unwrap()
                .unwrap();
            assert_eq!(response.id, 1);
        }
    }

    /// Reproductions for #98: when the connection closes, every pending request
    /// must be told, not just the one which observes it.
    mod connection_closed {
        use super::lost_wakeup::{Connection, Peer, Task, connection, reply, request};
        use super::*;
        use std::time::Duration;

        fn assert_failed(task: &mut Task, name: &str) {
            assert!(
                matches!(task.run_if_woken(), Poll::Ready(Err(_))),
                "{name} request was never told the connection closed"
            );
        }

        /// Send an error, after which the stream is only ever `Pending`, since
        /// the peer is still there.
        fn fail_stream(peer: &Peer) {
            peer.unbounded_send(Err(io::ErrorKind::ConnectionReset.into()))
                .unwrap();
        }

        /// The stream won't report anything more, so a new request can only
        /// fail if the connection remembers the error.
        fn assert_marked_closed(connection: &Connection) {
            assert!(
                connection.inner.closed.load(Ordering::Relaxed),
                "connection was not marked closed"
            );
            let mut later = connection.send(request(99));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(
                matches!(Pin::new(&mut later).poll(&mut cx), Poll::Ready(Err(_))),
                "request sent after the error did not fail"
            );
        }

        /// The reproduction from the issue, on a real executor.
        #[tokio::test]
        async fn spawned_requests_both_fail() {
            let (connection, peer) = connection();

            let first = tokio::spawn(connection.send(request(1)));
            tokio::task::yield_now().await;
            let second = tokio::spawn(connection.send(request(2)));
            tokio::task::yield_now().await;

            drop(peer);

            for (name, handle) in [("first", first), ("second", second)] {
                let error = tokio::time::timeout(Duration::from_secs(1), handle)
                    .await
                    .unwrap_or_else(|_| panic!("{name} request hung"))
                    .unwrap()
                    .unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
            }
        }

        #[test]
        fn every_pending_request_fails_on_eof() {
            let (connection, peer) = connection();
            let mut first = Task::start(&connection, 1);
            let mut second = Task::start(&connection, 2);
            let mut third = Task::start(&connection, 3);

            drop(peer);

            assert_failed(&mut first, "first");
            assert_failed(&mut second, "second");
            assert_failed(&mut third, "third");
        }

        #[test]
        fn every_pending_request_fails_on_stream_error() {
            let (connection, peer) = connection();
            let mut first = Task::start(&connection, 1);
            let mut second = Task::start(&connection, 2);

            fail_stream(&peer);

            // Only the request which reads the error gets it.
            assert!(matches!(
                first.run_if_woken(),
                Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::ConnectionReset
            ));
            assert_failed(&mut second, "second");
            assert_marked_closed(&connection);
        }

        /// The pool uses `is_open` to decide whether a connection can be reused.
        #[test]
        fn is_open_until_the_connection_closes() {
            let (connection, peer) = connection();
            assert!(PoolableConnection::<TestRequest>::is_open(&connection));

            let mut task = Task::start(&connection, 1);
            assert!(PoolableConnection::<TestRequest>::is_open(&connection));

            drop(peer);
            assert_failed(&mut task, "pending");
            assert!(!PoolableConnection::<TestRequest>::is_open(&connection));
        }

        /// A response which arrived before the close is still delivered.
        #[test]
        fn response_received_before_eof_is_delivered() {
            let (connection, peer) = connection();
            let mut first = Task::start(&connection, 1);
            let mut second = Task::start(&connection, 2);

            reply(&peer, 1);
            drop(peer);

            // The second request reads both the response and the EOF.
            assert_failed(&mut second, "second");
            assert!(matches!(
                first.run_if_woken(),
                Poll::Ready(Ok(TestResponse { id: 1, .. }))
            ));
        }

        #[test]
        fn every_pending_request_fails_when_driver_sees_eof() {
            let (connection, peer) = connection();
            let mut first = Task::start(&connection, 1);
            let mut second = Task::start(&connection, 2);

            let mut driver = connection.driver().into_future();
            let mut cx = Context::from_waker(Waker::noop());
            assert!(Pin::new(&mut driver).poll(&mut cx).is_pending());

            drop(peer);
            assert!(matches!(
                Pin::new(&mut driver).poll(&mut cx),
                Poll::Ready(Ok(()))
            ));
            drop(driver);

            assert_failed(&mut first, "first");
            assert_failed(&mut second, "second");
        }

        #[test]
        fn every_pending_request_fails_when_driver_sees_stream_error() {
            let (connection, peer) = connection();
            let mut first = Task::start(&connection, 1);
            let mut second = Task::start(&connection, 2);

            let mut driver = connection.driver().into_future();
            let mut cx = Context::from_waker(Waker::noop());
            assert!(Pin::new(&mut driver).poll(&mut cx).is_pending());

            fail_stream(&peer);
            assert!(matches!(
                Pin::new(&mut driver).poll(&mut cx),
                Poll::Ready(Err(_))
            ));
            drop(driver);

            assert_failed(&mut first, "first");
            assert_failed(&mut second, "second");
            assert_marked_closed(&connection);
        }

        /// Requests handed to a running driver are never polled for a response
        /// until something wakes them, so the driver has to wake them all.
        #[test]
        fn requests_sent_by_running_driver_fail_on_eof() {
            let (connection, peer) = connection();
            let mut driver = connection.driver().into_future();
            let mut cx = Context::from_waker(Waker::noop());
            assert!(Pin::new(&mut driver).poll(&mut cx).is_pending());

            let mut first = Task::start(&connection, 1);
            assert!(Pin::new(&mut driver).poll(&mut cx).is_pending());
            let mut second = Task::start(&connection, 2);
            assert!(Pin::new(&mut driver).poll(&mut cx).is_pending());

            drop(peer);
            assert!(matches!(
                Pin::new(&mut driver).poll(&mut cx),
                Poll::Ready(Ok(()))
            ));
            drop(driver);

            assert_failed(&mut first, "first");
            assert_failed(&mut second, "second");
        }

        /// A request still waiting in the send queue when the driver exits has
        /// to be told too.
        #[test]
        fn queued_request_fails_when_driver_sees_eof() {
            let (connection, peer) = connection();
            let mut driver = connection.driver().into_future();
            let mut cx = Context::from_waker(Waker::noop());
            assert!(Pin::new(&mut driver).poll(&mut cx).is_pending());

            // The driver holds the codec, so the first request fills the send
            // queue and the second waits for room.
            let mut first = Task::start(&connection, 1);
            let mut second = Task::start(&connection, 2);

            drop(peer);
            // The driver sends the first request, then reads the EOF.
            assert!(matches!(
                Pin::new(&mut driver).poll(&mut cx),
                Poll::Ready(Ok(()))
            ));
            drop(driver);

            assert_failed(&mut first, "sent");
            assert_failed(&mut second, "queued");
        }
    }

    /// Regression test for #96: a request sent directly by `try_enqueue_request`
    /// (no driver holding the codec) must still receive its response.
    #[test]
    fn test_try_enqueue_request_receives_response() {
        let mut connection =
            FramedConnection::<_, TestRequest, TestResponse>::new(MockCodec::new());
        let mut cx = Context::from_waker(Waker::noop());

        assert!(matches!(
            tower::Service::poll_ready(&mut connection, &mut cx),
            Poll::Ready(Ok(()))
        ));

        let mut future = connection.send(TestRequest {
            id: 1,
            data: "test".to_string(),
        });
        assert!(future.try_enqueue_request().unwrap());
        assert!(future.is_request_enqueued());

        // The peer replies only after the request has been sent.
        connection.inner.codec.lock().add_response(TestResponse {
            id: 1,
            result: "success".to_string(),
        });

        match Pin::new(&mut future).poll(&mut cx) {
            Poll::Ready(Ok(response)) => assert_eq!(response.result, "success"),
            other => panic!("expected the response to be delivered, got {other:?}"),
        }
    }

    #[derive(Default)]
    struct WakeFlag(AtomicBool);

    impl std::task::Wake for WakeFlag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    impl WakeFlag {
        fn woken(&self) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }

    fn request(id: u32) -> TestRequest {
        TestRequest {
            id,
            data: "test".to_string(),
        }
    }

    fn response(id: u32) -> TestResponse {
        TestResponse {
            id,
            result: "success".to_string(),
        }
    }

    fn ready_connection() -> FramedConnection<MockCodec, TestRequest, TestResponse> {
        let mut connection = FramedConnection::new(MockCodec::new());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            tower::Service::poll_ready(&mut connection, &mut cx),
            Poll::Ready(Ok(()))
        ));
        connection
    }

    /// A response read by a different response future must be kept for its owner.
    #[test]
    fn test_try_enqueued_response_read_by_another_future() {
        let connection = ready_connection();
        let mut cx = Context::from_waker(Waker::noop());

        let mut first = connection.send(request(1));
        assert!(first.try_enqueue_request().unwrap());
        // Flushes the first request, so the codec can accept another.
        assert!(Pin::new(&mut first).poll(&mut cx).is_pending());

        connection.inner.codec.lock().add_response(response(1));

        // The second future reads the first future's response off the codec.
        let mut second = connection.send(request(2));
        assert!(Pin::new(&mut second).poll(&mut cx).is_pending());

        assert!(matches!(
            Pin::new(&mut first).poll(&mut cx),
            Poll::Ready(Ok(TestResponse { id: 1, .. }))
        ));
    }

    /// A future waiting while someone else holds the codec (e.g. a driver) must
    /// be woken when its response is received.
    #[test]
    fn test_try_enqueued_future_is_woken_by_another_reader() {
        let connection = ready_connection();

        let mut future = connection.send(request(1));
        assert!(future.try_enqueue_request().unwrap());

        let inner = Arc::clone(&connection.inner);
        let codec = inner.codec.lock();

        let flag = Arc::new(WakeFlag::default());
        let waker = Waker::from(Arc::clone(&flag));
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut future).poll(&mut cx).is_pending());

        // Stands in for the codec holder reading the response.
        inner.inbox.recieve(response(1));
        drop(codec);

        assert!(flag.woken(), "future was never woken");
        assert!(matches!(
            Pin::new(&mut future).poll(&mut cx),
            Poll::Ready(Ok(TestResponse { id: 1, .. }))
        ));
    }

    /// The waker from the most recent poll is the one which must be woken.
    #[test]
    fn test_response_wakes_most_recent_waker() {
        let connection = ready_connection();
        let mut future = connection.send(request(1));

        let old = Arc::new(WakeFlag::default());
        let old_waker = Waker::from(Arc::clone(&old));
        let mut cx = Context::from_waker(&old_waker);
        assert!(Pin::new(&mut future).poll(&mut cx).is_pending());

        let new = Arc::new(WakeFlag::default());
        let new_waker = Waker::from(Arc::clone(&new));
        let mut cx = Context::from_waker(&new_waker);
        assert!(Pin::new(&mut future).poll(&mut cx).is_pending());

        connection.inner.inbox.recieve(response(1));

        assert!(new.woken(), "latest waker was never woken");
    }
}
