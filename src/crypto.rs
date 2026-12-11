//! Selection of the rustls cryptography provider.

use std::sync::Arc;

use rustls::crypto::CryptoProvider;

/// Get the cryptography provider to use when building TLS configurations.
///
/// A process-level provider installed by the application (see
/// [`CryptoProvider::install_default`]) always wins. Otherwise, the provider comes
/// from the enabled crate features, preferring `tls-aws-lc` over `tls-ring`.
///
/// Returns `None` when there is no installed provider and neither feature is
/// enabled. This function never installs a process-level provider.
pub fn crypto_provider() -> Option<Arc<CryptoProvider>> {
    if let Some(installed) = CryptoProvider::get_default() {
        return Some(installed.clone());
    }

    #[cfg(feature = "tls-aws-lc")]
    return Some(Arc::new(rustls::crypto::aws_lc_rs::default_provider()));

    #[cfg(all(feature = "tls-ring", not(feature = "tls-aws-lc")))]
    #[allow(deprecated)]
    return Some(Arc::new(rustls::crypto::ring::default_provider()));

    #[allow(unreachable_code)]
    None
}
