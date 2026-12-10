/// Installs aws-lc-rs as the process-wide rustls crypto provider, which
/// [`crate::grpc::GrpcConnection`] calls before setting up TLS.
///
/// The provider is process-wide and the first installation wins, so an
/// application that also builds other rustls clients should call this early in
/// `main` to use the same provider everywhere.
///
/// Safe to call repeatedly: an already-installed provider is kept as is.
pub fn install_default_crypto_provider() {
    // Applications often link both the ring and aws-lc-rs backends through
    // different dependencies, so rustls cannot pick a default on its own, and
    // tonic falls back to ring when its `tls-ring` feature is also enabled.
    // aws-lc-rs supports the post-quantum hybrid key exchange
    // (X25519MLKEM768) that ring lacks.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::crypto::CryptoProvider;

    #[test]
    fn repeated_installation_keeps_the_first_provider() {
        install_default_crypto_provider();
        let first = CryptoProvider::get_default().expect("provider must be installed");

        install_default_crypto_provider();
        let second = CryptoProvider::get_default().expect("provider must be installed");

        assert!(std::sync::Arc::ptr_eq(first, second));
    }
}
