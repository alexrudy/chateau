//! Client-side TLS connector and stream which can take action once the
//! handshake is complete to provide information about the connection.

use core::task::{Context, Poll};
use std::sync::Arc;
use std::task::ready;
use std::{fmt, io};
use std::{future::Future, pin::Pin};

use rustls::ClientConfig;
use std::net::ToSocketAddrs;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::client::pool::PoolableStream;
use crate::info::TlsConnectionInfo;
use crate::info::tls::HasTlsConnectionInfo;
use crate::info::{ConnectionInfo, HasConnectionInfo};
use crate::stream::tcp::TcpStream;
use crate::stream::tls::TlsHandshakeStream;

// NOTE: Individual fields are Box'd to reduce the resulting stack size
// of items that contain potential TLS connections.
//
// Without the Box here, enum variants can get as large as ~1100 bytes,
// which seems unnecessary to carry around on the stack.
enum State<IO> {
    Handshake(Box<tokio_rustls::Connect<IO>>),
    Streaming(Box<tokio_rustls::client::TlsStream<IO>>),
}

impl<IO> fmt::Debug for State<IO> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            State::Handshake(_) => f.write_str("State::Handshake"),
            State::Streaming(_) => write!(f, "State::Streaming"),
        }
    }
}

/// An error indicating an invalid domain was provided for TLS.
#[derive(Debug, thiserror::Error)]
#[error("Invalid domain: {0}")]
pub struct InvalidDomain(pub(crate) String);

/// A TLS stream, generic over the underlying IO.
///
/// This stream implements a delayed handshake by default, where
/// the handshake won't be completed until the first read/write
/// request to the underlying stream.
#[derive(Debug)]
pub struct TlsStream<IO>
where
    IO: HasConnectionInfo,
{
    state: State<IO>,
    info: ConnectionInfo<IO::Addr>,
    tls: Option<TlsConnectionInfo>,
}

impl<IO> HasConnectionInfo for TlsStream<IO>
where
    IO: HasConnectionInfo,
    IO::Addr: Clone,
{
    type Addr = IO::Addr;

    fn info(&self) -> ConnectionInfo<Self::Addr> {
        self.info.clone()
    }
}

impl<IO> HasTlsConnectionInfo for TlsStream<IO>
where
    IO: HasConnectionInfo,
    IO::Addr: Clone,
{
    fn tls_info(&self) -> Option<&TlsConnectionInfo> {
        self.tls.as_ref()
    }
}

impl<IO> TlsHandshakeStream for TlsStream<IO>
where
    IO: HasConnectionInfo + AsyncRead + AsyncWrite + Send + Unpin,
    IO::Addr: Send + Unpin,
{
    fn poll_handshake(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        self.handshake(cx, |_, _| Poll::Ready(Ok(())))
    }
}

impl<IO> TlsStream<IO>
where
    IO: HasConnectionInfo + AsyncRead + AsyncWrite + Unpin,
    IO::Addr: Clone,
{
    /// Tries to create a new TLS stream from the given IO, with a domain name and TLS configuration.
    pub fn try_new(
        stream: IO,
        hostname: &str,
        config: Arc<ClientConfig>,
    ) -> Result<Self, InvalidDomain> {
        let server_name = rustls::pki_types::ServerName::try_from(hostname)
            .map_err(|_| InvalidDomain(hostname.into()))?
            .to_owned();

        let info = stream.info();
        let connect = tokio_rustls::TlsConnector::from(config).connect(server_name, stream);

        Ok(Self {
            state: State::Handshake(Box::new(connect)),
            info,
            tls: None,
        })
    }

    /// Create a new TLS stream from the given IO, with a domain name and TLS configuration.
    pub fn new(stream: IO, hostname: &str, config: Arc<ClientConfig>) -> Self {
        Self::try_new(stream, hostname, config).expect("should be valid dns name")
    }
}

impl TlsStream<TcpStream> {
    /// Connect to the given tcp address, using the given domain name and TLS configuration.
    pub async fn connect<A: ToSocketAddrs + Send + 'static>(
        addr: A,
        domain: &str,
        config: Arc<ClientConfig>,
    ) -> io::Result<Self> {
        let addr = addr
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "No addresses available"))?;

        let stream = TcpStream::connect(addr).await?;
        Self::try_new(stream, domain, config)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "Invalid domain for TLS"))
    }
}

impl<IO> TlsStream<IO>
where
    IO: HasConnectionInfo + AsyncRead + AsyncWrite + Unpin,
{
    fn handshake<F, R>(&mut self, cx: &mut Context, action: F) -> Poll<io::Result<R>>
    where
        F: FnOnce(&mut tokio_rustls::client::TlsStream<IO>, &mut Context) -> Poll<io::Result<R>>,
    {
        match self.state {
            State::Handshake(ref mut connect) => match ready!(Pin::new(connect).poll(cx)) {
                Ok(mut stream) => {
                    // Take some action here when the handshake happens
                    let (_, client_info) = stream.get_ref();
                    let info = TlsConnectionInfo::client(client_info);

                    self.tls = Some(info);

                    // Back to processing the stream
                    let result = action(&mut stream, cx);
                    self.state = State::Streaming(Box::new(stream));
                    result
                }
                Err(err) => Poll::Ready(Err(err)),
            },
            State::Streaming(ref mut stream) => action(stream, cx),
        }
    }
}

impl<IO> PoolableStream for TlsStream<IO>
where
    IO: HasConnectionInfo + PoolableStream,
    IO::Addr: Unpin,
{
    fn can_share(&self) -> bool {
        match &self.state {
            State::Handshake(connect) => connect
                .get_ref()
                .map(|stream| stream.can_share())
                .unwrap_or(false),
            State::Streaming(tls_stream) => tls_stream.get_ref().0.can_share(),
        }
    }
}

impl<IO> AsyncRead for TlsStream<IO>
where
    IO: HasConnectionInfo + AsyncRead + AsyncWrite + Unpin,
    IO::Addr: Unpin,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context,
        buf: &mut ReadBuf,
    ) -> Poll<io::Result<()>> {
        let pin = self.get_mut();
        pin.handshake(cx, |stream, cx| Pin::new(stream).poll_read(cx, buf))
    }
}

impl<IO> AsyncWrite for TlsStream<IO>
where
    IO: HasConnectionInfo + AsyncRead + AsyncWrite + Unpin,
    IO::Addr: Unpin,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let pin = self.get_mut();
        pin.handshake(cx, |stream, cx| Pin::new(stream).poll_write(cx, buf))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.state {
            State::Handshake(_) => Poll::Ready(Ok(())),
            State::Streaming(ref mut stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.state {
            State::Handshake(_) => Poll::Ready(Ok(())),
            State::Streaming(ref mut stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

#[cfg(all(test, any(feature = "tls-ring", feature = "tls-aws-lc")))]
mod test {
    use super::*;
    use crate::client::try_default_tls_config;

    #[tokio::test]
    async fn connect_with_invalid_domain_is_an_error() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let config = Arc::new(try_default_tls_config().unwrap());

        let error = TlsStream::connect(addr, "not a hostname", config)
            .await
            .unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
}
