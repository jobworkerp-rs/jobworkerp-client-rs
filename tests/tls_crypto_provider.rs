//! The rustls default provider is process-wide state, so this lives in its own
//! test binary: nothing else can have installed a provider before it runs.

use jobworkerp_client::grpc::GrpcConnection;
use rustls::NamedGroup;
use rustls::crypto::CryptoProvider;

/// A port nothing listens on, so the connection fails after TLS is set up.
fn unused_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
    listener.local_addr().expect("local address").port()
}

#[tokio::test]
async fn tls_connection_installs_post_quantum_provider() {
    assert!(
        CryptoProvider::get_default().is_none(),
        "no provider may be installed before the connection"
    );

    let addr = format!("https://127.0.0.1:{}", unused_port());
    let result = GrpcConnection::new(addr, None, true).await;
    assert!(result.is_err(), "nothing listens on the port");

    let provider = CryptoProvider::get_default().expect("provider must be installed");
    let groups: Vec<NamedGroup> = provider.kx_groups.iter().map(|g| g.name()).collect();
    assert!(
        groups.contains(&NamedGroup::X25519MLKEM768),
        "expected X25519MLKEM768 in {groups:?}"
    );
}
