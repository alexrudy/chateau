//! Listening on a [`BindAddr`].

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::info::{
    Address, ConnectionInfo, HasConnectionInfo, HasTlsConnectionInfo, TlsConnectionInfo,
};
use crate::server::Accept;
use crate::stream::tcp::{TcpListener, TcpStream};
use crate::stream::unix::{UnixAddr, UnixStream};

use super::{BindAddr, BindUnixListener, InterfaceAddr, interface, systemd};

/// An error binding a [`BindAddr`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BindError {
    /// The listener couldn't be created.
    #[error("unable to bind {address}")]
    Bind {
        /// The address which was being bound.
        address: BindAddr,
        /// The underlying error.
        #[source]
        source: io::Error,
    },

    /// The network interfaces of this host couldn't be listed.
    #[error("unable to list network interfaces")]
    Interfaces(#[source] io::Error),

    /// The interface doesn't exist, or none of its addresses match.
    #[error("no address matches {0}")]
    NoMatchingAddress(InterfaceAddr),

    /// The address can't be bound.
    #[error("{0} can't be bound, create a duplex pair instead")]
    Unsupported(BindAddr),
}

impl BindAddr {
    /// Start listening on this address.
    ///
    /// For unix sockets, an existing socket file which nothing is listening on is removed
    /// first. See [`BindUnixListener`] for when the file is removed afterwards.
    ///
    /// Two processes binding the same stale path at the same moment can both succeed,
    /// leaving only one of them reachable.
    ///
    /// # Errors
    ///
    /// A systemd address is an error if systemd didn't pass a matching socket to this
    /// process, or if the socket already has a listener.
    ///
    /// Duplex addresses always return [`BindError::Unsupported`].
    pub async fn bind(&self) -> Result<BindListener, BindError> {
        let failed = |source| BindError::Bind {
            address: self.clone(),
            source,
        };

        let socket = match self {
            BindAddr::Ip(address) => *address,
            BindAddr::If(address) => interface::resolve(address)
                .map_err(BindError::Interfaces)?
                .ok_or_else(|| BindError::NoMatchingAddress(address.clone()))?,
            BindAddr::Unix(address) => {
                let path = address
                    .path()
                    .ok_or_else(|| BindError::Unsupported(self.clone()))?;
                return BindUnixListener::bind(path)
                    .await
                    .map(BindListener::Unix)
                    .map_err(failed);
            }
            BindAddr::Systemd(address) => return systemd::listen(address).map_err(failed),
            #[cfg(feature = "duplex")]
            BindAddr::Duplex(_) => return Err(BindError::Unsupported(self.clone())),
        };

        TcpListener::bind(socket)
            .await
            .map(BindListener::Tcp)
            .map_err(failed)
    }
}

/// A listener for a bound [`BindAddr`].
#[derive(Debug)]
#[non_exhaustive]
pub enum BindListener {
    /// A TCP listener.
    Tcp(TcpListener),

    /// A unix socket listener.
    Unix(BindUnixListener),
}

impl BindListener {
    /// The local address of this listener, which includes the port chosen when binding port 0.
    pub fn local_addr(&self) -> io::Result<BindStreamAddr> {
        match self {
            BindListener::Tcp(listener) => listener.local_addr().map(BindStreamAddr::Tcp),
            BindListener::Unix(listener) => listener
                .local_addr()
                .and_then(UnixAddr::try_from)
                .map(BindStreamAddr::Unix),
        }
    }
}

impl Accept for BindListener {
    type Connection = BindStream;
    type Error = io::Error;

    fn poll_accept(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Self::Connection>> {
        match self.get_mut() {
            BindListener::Tcp(listener) => {
                Accept::poll_accept(Pin::new(listener), cx).map_ok(BindStream::Tcp)
            }
            BindListener::Unix(listener) => {
                Accept::poll_accept(Pin::new(listener.listener_mut()), cx).map_ok(BindStream::Unix)
            }
        }
    }
}

/// The address of one end of a [`BindStream`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BindStreamAddr {
    /// A TCP address.
    Tcp(SocketAddr),

    /// A unix socket address.
    Unix(UnixAddr),
}

impl fmt::Display for BindStreamAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BindStreamAddr::Tcp(address) => address.fmt(f),
            BindStreamAddr::Unix(address) => address.fmt(f),
        }
    }
}

impl Address for BindStreamAddr {
    fn inner(&self) -> Option<&dyn Address> {
        match self {
            BindStreamAddr::Tcp(address) => Some(address),
            BindStreamAddr::Unix(address) => Some(address),
        }
    }
}

/// A connection accepted by a [`BindListener`].
#[derive(Debug)]
#[pin_project::pin_project(project = BindStreamProjection)]
#[non_exhaustive]
pub enum BindStream {
    /// A TCP stream.
    Tcp(#[pin] TcpStream),

    /// A unix stream.
    Unix(#[pin] UnixStream),
}

impl HasConnectionInfo for BindStream {
    type Addr = BindStreamAddr;

    fn info(&self) -> ConnectionInfo<Self::Addr> {
        match self {
            BindStream::Tcp(stream) => stream.info().map(BindStreamAddr::Tcp),
            BindStream::Unix(stream) => stream.info().map(BindStreamAddr::Unix),
        }
    }
}

impl HasTlsConnectionInfo for BindStream {
    fn tls_info(&self) -> Option<&TlsConnectionInfo> {
        None
    }
}

impl AsyncRead for BindStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.project() {
            BindStreamProjection::Tcp(stream) => stream.poll_read(cx, buf),
            BindStreamProjection::Unix(stream) => stream.poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for BindStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.project() {
            BindStreamProjection::Tcp(stream) => stream.poll_write(cx, buf),
            BindStreamProjection::Unix(stream) => stream.poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.project() {
            BindStreamProjection::Tcp(stream) => stream.poll_flush(cx),
            BindStreamProjection::Unix(stream) => stream.poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.project() {
            BindStreamProjection::Tcp(stream) => stream.poll_shutdown(cx),
            BindStreamProjection::Unix(stream) => stream.poll_shutdown(cx),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.project() {
            BindStreamProjection::Tcp(stream) => stream.poll_write_vectored(cx, bufs),
            BindStreamProjection::Unix(stream) => stream.poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            BindStream::Tcp(stream) => stream.is_write_vectored(),
            BindStream::Unix(stream) => stream.is_write_vectored(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::conn::AcceptExt as _;
    use static_assertions::assert_impl_all;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    assert_impl_all!(BindStream: Send, Sync, Unpin, AsyncRead, AsyncWrite);
    assert_impl_all!(BindError: Send, Sync, std::error::Error);

    async fn exchange<C>(listener: BindListener, client: C)
    where
        C: Future<Output = io::Result<BindStream>>,
    {
        let (mut client, mut server) = tokio::try_join!(client, listener.accept()).unwrap();

        client.write_all(b"hello").await.unwrap();
        let mut buf = [0; 5];
        server.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello");
    }

    #[tokio::test]
    async fn bind_ip() {
        let address: BindAddr = "ip/127.0.0.1:0".parse().unwrap();
        let listener = address.bind().await.unwrap();
        let BindStreamAddr::Tcp(local) = listener.local_addr().unwrap() else {
            panic!("expected a TCP listener");
        };

        exchange(listener, async {
            TcpStream::connect(local).await.map(BindStream::Tcp)
        })
        .await;
    }

    #[tokio::test]
    async fn bind_unix() {
        let path = std::env::temp_dir().join(format!("chateau-bind-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let address: BindAddr = format!("unix/{}", path.display()).parse().unwrap();
        let listener = address.bind().await.unwrap();

        exchange(listener, async {
            UnixStream::connect(&path).await.map(BindStream::Unix)
        })
        .await;
    }

    #[tokio::test]
    async fn bind_interface() {
        let loopback = if_addrs::get_if_addrs()
            .unwrap()
            .into_iter()
            .find(|i| i.ip() == std::net::IpAddr::from([127, 0, 0, 1]))
            .expect("a loopback interface");
        let address: BindAddr = format!("if/{}:0?version=V4&scope=loopback", loopback.name)
            .parse()
            .unwrap();
        let listener = address.bind().await.unwrap();

        match listener.local_addr().unwrap() {
            BindStreamAddr::Tcp(local) => assert!(local.ip().is_loopback()),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[tokio::test]
    async fn bind_missing_interface() {
        let address: BindAddr = "if/missing0:0".parse().unwrap();
        assert!(matches!(
            address.bind().await,
            Err(BindError::NoMatchingAddress(_))
        ));
    }

    #[cfg(feature = "duplex")]
    #[tokio::test]
    async fn bind_duplex_is_an_error() {
        let address: BindAddr = "duplex/".parse().unwrap();
        assert!(matches!(
            address.bind().await,
            Err(BindError::Unsupported(_))
        ));
    }
}
