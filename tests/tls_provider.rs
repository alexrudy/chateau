//! The default TLS configuration must not depend on, or install, a process-level
//! crypto provider. This lives in its own test binary so that no other test can
//! install one first.
#![cfg(all(feature = "client", feature = "tls"))]

use chateau::client::try_default_tls_config;
use rustls::crypto::CryptoProvider;

#[test]
fn default_config_does_not_install_a_provider() {
    let result = try_default_tls_config();

    #[cfg(any(feature = "tls-ring", feature = "tls-aws-lc"))]
    result.expect("a backend feature supplies the provider");

    #[cfg(not(any(feature = "tls-ring", feature = "tls-aws-lc")))]
    assert!(matches!(
        result,
        Err(chateau::client::TlsConfigError::NoCryptoProvider)
    ));

    assert!(CryptoProvider::get_default().is_none());
}
