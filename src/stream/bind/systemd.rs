//! Listening on sockets passed by systemd socket activation.
//!
//! systemd passes sockets as consecutive file descriptors, starting at 3, and describes
//! them in the `LISTEN_PID`, `LISTEN_FDS` and `LISTEN_FDNAMES` environment variables.
//! See `sd_listen_fds(3)`.

use std::collections::HashSet;
use std::env;
use std::fmt;
use std::io;
use std::net::TcpListener as StdTcpListener;
use std::os::fd::{BorrowedFd, FromRawFd as _, OwnedFd, RawFd};
use std::os::unix::net::UnixListener as StdUnixListener;
use std::sync::{Mutex, PoisonError};

use socket2::{Domain, SockRef, Type};

use crate::stream::tcp::TcpListener;
use crate::stream::unix::UnixListener;

use super::{BindListener, BindUnixListener};

/// The first file descriptor passed by systemd.
const FIRST_FD: RawFd = 3;

/// File descriptors which already belong to a listener.
static TAKEN: Mutex<Option<HashSet<RawFd>>> = Mutex::new(None);

/// A socket passed to this process by systemd.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct SystemdAddr {
    /// The name of the socket, set by `FileDescriptorName=` in the `.socket` unit.
    /// systemd uses the name of the unit, such as `app.socket`, when it isn't set.
    pub name: String,

    /// Which socket to use, counting from 0, when several share the name.
    pub index: Option<usize>,
}

impl SystemdAddr {
    /// The only socket with this name.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            index: None,
        }
    }

    pub(super) fn parse(address: &str) -> Option<Self> {
        // systemd doesn't allow `:` in names, so it can separate the index.
        let (name, index) = match address.split_once(':') {
            Some((name, index)) => (name, Some(index.parse().ok()?)),
            None => (address, None),
        };

        (!name.is_empty()).then(|| Self {
            name: name.to_owned(),
            index,
        })
    }
}

impl fmt::Display for SystemdAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)?;
        if let Some(index) = self.index {
            write!(f, ":{index}")?;
        }
        Ok(())
    }
}

/// The environment variables describing the passed sockets.
#[derive(Debug, Default)]
struct Activation {
    pid: Option<String>,
    fds: Option<String>,
    names: Option<String>,
}

impl Activation {
    fn from_env() -> Self {
        Self {
            pid: env::var("LISTEN_PID").ok(),
            fds: env::var("LISTEN_FDS").ok(),
            names: env::var("LISTEN_FDNAMES").ok(),
        }
    }

    /// Find the file descriptor for an address, in a process with the given ID.
    fn find(&self, address: &SystemdAddr, pid: u32) -> io::Result<RawFd> {
        let not_found = |message: String| io::Error::new(io::ErrorKind::NotFound, message);
        let invalid = |message: &str| io::Error::new(io::ErrorKind::InvalidData, message);

        // The variables are inherited by child processes, which don't own the sockets.
        if self.pid.as_deref().and_then(|p| p.parse().ok()) != Some(pid) {
            return Err(not_found("no sockets were passed to this process".into()));
        }

        let count: RawFd = self
            .fds
            .as_deref()
            .and_then(|count| count.parse().ok())
            .filter(|count| (0..=RawFd::MAX - FIRST_FD).contains(count))
            .ok_or_else(|| invalid("LISTEN_FDS is not a valid count"))?;

        // Without names, systemd's own library calls every socket `unknown`.
        let names: Vec<&str> = match &self.names {
            Some(names) => names.split(':').collect(),
            None => Vec::new(),
        };
        let mut matching = (0..count).filter(|&offset| {
            let name = names.get(offset as usize).copied().unwrap_or("unknown");
            name == address.name
        });

        let offset = match address.index {
            Some(index) => matching.nth(index),
            None => {
                let first = matching.next();
                if matching.next().is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "several sockets have this name, choose one with an index",
                    ));
                }
                first
            }
        };

        offset
            .map(|offset| FIRST_FD + offset)
            .ok_or_else(|| not_found(format!("systemd passed no socket matching {address}")))
    }
}

/// Take ownership of a passed file descriptor, after checking that it can be listened on.
///
/// Each descriptor can only be taken once.
fn take(fd: RawFd) -> io::Result<BindListener> {
    let mut taken = TAKEN.lock().unwrap_or_else(PoisonError::into_inner);
    let taken = taken.get_or_insert_default();
    if taken.contains(&fd) {
        return Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "this socket already has a listener",
        ));
    }

    // Fails if the descriptor isn't open, which `borrow_raw` requires.
    // SAFETY: `F_SETFD` only changes a flag, and is safe to call with any integer.
    if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
        return Err(io::Error::last_os_error());
    }

    // SAFETY: the descriptor is open, and nothing in this module closes it while borrowed.
    let domain = check(unsafe { BorrowedFd::borrow_raw(fd) })?;

    // SAFETY: systemd passed this descriptor to this process to own, and `TAKEN` ensures
    // that it is only given an owner once.
    let socket = unsafe { OwnedFd::from_raw_fd(fd) };
    taken.insert(fd);

    if domain == Domain::UNIX {
        let listener = StdUnixListener::from(socket);
        listener.set_nonblocking(true)?;
        let listener = UnixListener::from_std(listener)?;
        Ok(BindListener::Unix(BindUnixListener::inherited(listener)))
    } else {
        let listener = StdTcpListener::from(socket);
        listener.set_nonblocking(true)?;
        TcpListener::from_std(listener).map(BindListener::Tcp)
    }
}

/// Check that a descriptor is a listening stream socket, returning its domain.
fn check(fd: BorrowedFd<'_>) -> io::Result<Domain> {
    let unsupported = |message| Err(io::Error::new(io::ErrorKind::Unsupported, message));
    let socket = SockRef::from(&fd);

    if socket.r#type()? != Type::STREAM {
        return unsupported("not a stream socket");
    }

    // Other systems have no portable way to ask, and don't run systemd.
    #[cfg(target_os = "linux")]
    if !is_listening(std::os::fd::AsRawFd::as_raw_fd(&fd))? {
        return unsupported("not a listening socket, is the unit using `Accept=yes`?");
    }

    let domain = socket.local_addr()?.domain();
    if ![Domain::IPV4, Domain::IPV6, Domain::UNIX].contains(&domain) {
        return unsupported("not a TCP or unix socket");
    }

    Ok(domain)
}

#[cfg(target_os = "linux")]
fn is_listening(fd: RawFd) -> io::Result<bool> {
    let mut value: libc::c_int = 0;
    let mut length = size_of::<libc::c_int>() as libc::socklen_t;

    // SAFETY: `value` and `length` are valid for writes, and `length` is the size of `value`.
    let result = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_ACCEPTCONN,
            (&raw mut value).cast(),
            &raw mut length,
        )
    };

    if result == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(value != 0)
    }
}

/// Listen on the socket which systemd passed for an address.
pub(super) fn listen(address: &SystemdAddr) -> io::Result<BindListener> {
    let fd = Activation::from_env().find(address, std::process::id())?;
    take(fd)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::AsRawFd as _;
    use std::sync::atomic::{AtomicI32, Ordering};

    /// Move a socket to a descriptor number which no other test uses, as `TAKEN`
    /// remembers numbers after their sockets are closed.
    fn own_fd(socket: impl Into<OwnedFd>) -> RawFd {
        static NEXT: AtomicI32 = AtomicI32::new(100);

        let socket = socket.into();
        let minimum = NEXT.fetch_add(10, Ordering::Relaxed);
        // SAFETY: `F_DUPFD_CLOEXEC` only creates a new descriptor.
        let fd = unsafe { libc::fcntl(socket.as_raw_fd(), libc::F_DUPFD_CLOEXEC, minimum) };
        assert!(fd >= minimum, "{}", io::Error::last_os_error());
        fd
    }

    fn activation(names: Option<&str>, count: &str) -> Activation {
        Activation {
            pid: Some("42".into()),
            fds: Some(count.into()),
            names: names.map(Into::into),
        }
    }

    fn find(activation: &Activation, address: &str) -> Result<RawFd, io::ErrorKind> {
        let address = SystemdAddr::parse(address).unwrap();
        activation.find(&address, 42).map_err(|error| error.kind())
    }

    #[test]
    fn finds_sockets_by_name_and_index() {
        let passed = activation(Some("web:admin:web"), "3");

        assert_eq!(find(&passed, "admin"), Ok(4));
        assert_eq!(find(&passed, "web:0"), Ok(3));
        assert_eq!(find(&passed, "web:1"), Ok(5));
        assert_eq!(find(&passed, "web"), Err(io::ErrorKind::InvalidInput));
        assert_eq!(find(&passed, "web:2"), Err(io::ErrorKind::NotFound));
        assert_eq!(find(&passed, "other"), Err(io::ErrorKind::NotFound));
    }

    #[test]
    fn names_are_optional() {
        assert_eq!(find(&activation(None, "1"), "unknown"), Ok(3));
    }

    #[test]
    fn ignores_sockets_for_another_process() {
        let passed = activation(Some("web"), "1");
        let address = SystemdAddr::new("web");

        let error = passed.find(&address, 43).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert!(Activation::default().find(&address, 42).is_err());
    }

    #[test]
    fn rejects_a_bad_count() {
        for count in ["-1", "many", "2147483647"] {
            let passed = activation(Some("web"), count);
            assert_eq!(find(&passed, "web"), Err(io::ErrorKind::InvalidData));
        }
    }

    #[tokio::test]
    async fn takes_a_socket_once() {
        let fd = own_fd(StdTcpListener::bind("127.0.0.1:0").unwrap());

        let _listener = take(fd).unwrap();
        assert_eq!(take(fd).unwrap_err().kind(), io::ErrorKind::AddrInUse);
    }

    #[tokio::test]
    async fn leaves_the_socket_file_of_a_unix_socket() {
        let path = std::env::temp_dir().join(format!("ch-sd-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let fd = own_fd(StdUnixListener::bind(&path).unwrap());

        let listener = take(fd).unwrap();
        assert!(matches!(listener, BindListener::Unix(_)));
        drop(listener);

        assert!(path.exists());
        std::fs::remove_file(&path).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn rejects_a_connected_socket() {
        let (stream, _peer) = std::os::unix::net::UnixStream::pair().unwrap();
        let error = take(own_fd(stream)).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
    }

    #[tokio::test]
    async fn rejects_other_sockets() {
        let fd = own_fd(std::net::UdpSocket::bind("127.0.0.1:0").unwrap());
        let error = take(fd).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);

        // The descriptor wasn't taken, so it is still open.
        // SAFETY: the descriptor is ours, and nothing else owns it.
        let socket = std::net::UdpSocket::from(unsafe { OwnedFd::from_raw_fd(fd) });
        socket.local_addr().unwrap();
    }
}
