//! Client implementations

pub mod builder;
pub mod conn;
pub mod pool;

use tower::ServiceExt;

use crate::services::SharedService;

use self::builder::NeedsProtocol;
use self::builder::NeedsRequest;
use self::builder::NeedsTransport;
pub use self::pool::manager::ConnectionManagerConfig as PoolConfig;
pub use self::pool::service::ConnectionPoolLayer;
pub use self::pool::service::ConnectionPoolService;
pub use self::pool::service::{ConnectionManagerLayer, ConnectionManagerService};

/// An error returned when the default TLS client configuration can't be built.
#[cfg(feature = "tls")]
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TlsConfigError {
    /// No cryptography provider is available.
    #[error(
        "no TLS crypto provider: enable the `tls-aws-lc` or `tls-ring` feature, \
         or call `rustls::crypto::CryptoProvider::install_default()`"
    )]
    NoCryptoProvider,

    /// The platform's native certificates could not be loaded.
    #[error("could not load platform certificates: {0}")]
    NativeCerts(#[source] rustls_native_certs::Error),

    /// The runtime shut down before the configuration was loaded.
    #[error("loading the TLS configuration was cancelled")]
    Cancelled,

    /// rustls rejected a certificate or the crypto provider.
    #[error("invalid TLS configuration: {0}")]
    Rustls(#[from] rustls::Error),
}

#[cfg(feature = "tls")]
/// Get a default TLS client configuration by loading the platform's native certificates.
///
/// The cryptography provider is chosen by [`crate::crypto::crypto_provider`].
///
/// # Panics
///
/// Panics if the configuration can't be built. Use [`try_default_tls_config`] to
/// handle the error instead.
pub fn default_tls_config() -> rustls::ClientConfig {
    try_default_tls_config().unwrap_or_else(|error| panic!("{error}"))
}

#[cfg(feature = "tls")]
/// Get a default TLS client configuration by loading the platform's native certificates,
/// returning an error if it can't be built.
///
/// The cryptography provider is chosen by [`crate::crypto::crypto_provider`].
pub fn try_default_tls_config() -> Result<rustls::ClientConfig, TlsConfigError> {
    let provider = crate::crypto::crypto_provider().ok_or(TlsConfigError::NoCryptoProvider)?;
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?;

    let native = rustls_native_certs::load_native_certs();
    if let Some(error) = native.errors.into_iter().next() {
        return Err(TlsConfigError::NativeCerts(error));
    }

    let mut roots = rustls::RootCertStore::empty();
    for cert in native.certs {
        roots.add(cert)?;
    }

    let mut cfg = builder.with_root_certificates(roots).with_no_client_auth();

    cfg.alpn_protocols.push(b"h2".to_vec());
    cfg.alpn_protocols.push(b"http/1.1".to_vec());
    Ok(cfg)
}

/// Simple wrapper struct for clients
#[derive(Debug, Clone)]
pub struct Client<Req, Res, Err> {
    service: SharedService<Req, Res, Err>,
}

impl<Req, Res, Err> Client<Req, Res, Err> {
    /// Send a request
    pub async fn request(&self, request: Req) -> Result<Res, Err> {
        self.service.clone().oneshot(request).await
    }

    /// Create a new client builder
    pub fn builder() -> builder::ClientBuilder<NeedsTransport, NeedsProtocol, NeedsRequest> {
        builder::ClientBuilder::new()
    }
}
