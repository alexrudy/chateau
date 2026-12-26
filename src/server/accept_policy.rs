//! Policies for handling errors from an [`Accept`](super::Accept) implementation.
//!
//! When the acceptor fails, the [`Server`](super::Server) asks its [`AcceptPolicy`]
//! what to do. The policy can drop the error and keep going, wait before trying
//! again, or stop serving. A policy keeps whatever state it needs, such as the
//! number of failures in a row, and is told when an accept succeeds so it can reset.

use std::io;
use std::time::Duration;

/// What the server does after the acceptor returns an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcceptAction {
    /// Drop this error and accept again immediately.
    Continue,
    /// Wait for this long, then accept again.
    Backoff(Duration),
    /// Stop serving, and return the error from the server.
    Fail,
}

/// Decides how the server reacts to accept errors.
///
/// Policies must be `Send + Sync`, so that the [`Server`](super::Server) stays `Sync`.
/// A policy which needs mutable state can use atomics or a `Mutex`.
///
/// Closures of the form `FnMut(&io::Error) -> AcceptAction` implement this trait,
/// so a stateless policy can be a closure. A stateful policy can implement the
/// trait directly.
///
/// The server only consults the policy for errors which are [`io::Error`]s. Any
/// other error fails the server.
pub trait AcceptPolicy: Send + Sync {
    /// Decide what to do after an accept error.
    fn on_error(&mut self, error: &io::Error) -> AcceptAction;

    /// Called after a connection is accepted successfully.
    ///
    /// Stateful policies can use this to reset their state.
    fn on_success(&mut self) {}
}

impl<F> AcceptPolicy for F
where
    F: FnMut(&io::Error) -> AcceptAction + Send + Sync,
{
    fn on_error(&mut self, error: &io::Error) -> AcceptAction {
        self(error)
    }
}

/// The policy a server uses unless [`Server::with_accept_policy`](super::Server::with_accept_policy) is called.
///
/// - Connections which the peer abandoned before they were accepted
///   (`ConnectionAborted`, `ConnectionReset`, `Interrupted`) are skipped at once.
/// - On Linux and Android, network errors which `accept(2)` reports for a connection
///   that failed before it was accepted (`ENETDOWN`, `EPROTO`, `ENOPROTOOPT`,
///   `EHOSTDOWN`, `ENONET`, `EHOSTUNREACH`, `EOPNOTSUPP`, `ENETUNREACH`, and `EPERM`
///   for a firewall refusing the connection) are skipped at once. Each one belongs
///   to a single client, so the listener is still usable.
/// - Resource exhaustion (`EMFILE`, `ENFILE`, `ENOBUFS`, `ENOMEM`) backs off. The delay
///   starts at 1ms, doubles after each consecutive failure, and is capped at 1s. A
///   successful accept resets it. The server keeps retrying until the resource
///   frees up.
/// - Anything else fails the server, as it did before accept policies existed.
#[derive(Debug, Default, Clone)]
pub struct DefaultAcceptPolicy {
    failures: u32,
}

const MIN_BACKOFF: Duration = Duration::from_millis(1);
const MAX_BACKOFF: Duration = Duration::from_secs(1);

impl AcceptPolicy for DefaultAcceptPolicy {
    fn on_error(&mut self, error: &io::Error) -> AcceptAction {
        match error.kind() {
            io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted => AcceptAction::Continue,
            _ if is_pending_network_error(error) => AcceptAction::Continue,
            _ if is_resource_exhaustion(error) => {
                let delay = MIN_BACKOFF
                    .saturating_mul(2u32.saturating_pow(self.failures))
                    .min(MAX_BACKOFF);
                self.failures = self.failures.saturating_add(1);
                AcceptAction::Backoff(delay)
            }
            _ => AcceptAction::Fail,
        }
    }

    fn on_success(&mut self) {
        self.failures = 0;
    }
}

/// Network errors which Linux's `accept(2)` returns for a connection that failed
/// before it was accepted. Other platforms do not report these from `accept`.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn is_pending_network_error(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(
            libc::ENETDOWN
                | libc::EPROTO
                | libc::ENOPROTOOPT
                | libc::EHOSTDOWN
                | libc::ENONET
                | libc::EHOSTUNREACH
                | libc::EOPNOTSUPP
                | libc::ENETUNREACH
                | libc::EPERM
        )
    )
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn is_pending_network_error(_: &io::Error) -> bool {
    false
}

#[cfg(unix)]
fn is_resource_exhaustion(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM)
    )
}

#[cfg(not(unix))]
fn is_resource_exhaustion(_: &io::Error) -> bool {
    false
}
