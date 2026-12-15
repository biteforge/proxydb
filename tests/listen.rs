// The mTLS listener (docs/plan/lean-runtime.md, phase R): handshakes run
// concurrently and time out, so a client that never speaks TLS can't stop
// anyone else connecting.

use std::time::{Duration, Instant};

use proxydb::client::{connect_mtls, TlsConfig};
use proxydb::{ListenOptions, ProxyServer};
use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair};
use tarpc::context;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};

struct Pki {
    _dir: tempfile::TempDir,
    server_cert: String,
    server_key: String,
    ca: String,
    client: TlsConfig,
}

fn write(dir: &std::path::Path, name: &str, pem: String) -> String {
    let path = dir.join(name);
    std::fs::write(&path, pem).unwrap();
    path.to_string_lossy().into_owned()
}

// One CA signing both sides, as docs/cert.md sets up.
fn make_pki() -> Pki {
    let dir = tempfile::tempdir().unwrap();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();

    let leaf = |name: &str, purpose: ExtendedKeyUsagePurpose| {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![name.to_string()]).unwrap();
        params.extended_key_usages = vec![purpose];
        (params.signed_by(&key, &ca, &ca_key).unwrap(), key)
    };
    let (server, server_key) = leaf("localhost", ExtendedKeyUsagePurpose::ServerAuth);
    let (client, client_key) = leaf("works-server.local", ExtendedKeyUsagePurpose::ClientAuth);

    let ca_path = write(dir.path(), "ca.pem", ca.pem());
    Pki {
        server_cert: write(dir.path(), "server.pem", server.pem()),
        server_key: write(dir.path(), "server.key", server_key.serialize_pem()),
        client: TlsConfig {
            client_cert_path: write(dir.path(), "client.pem", client.pem()),
            client_key_path: write(dir.path(), "client.key", client_key.serialize_pem()),
            server_ca_path: ca_path.clone(),
            server_name: "localhost".into(),
        },
        ca: ca_path,
        _dir: dir,
    }
}

// A listener on a free loopback port, serving until the test ends.
async fn listen(pki: &Pki, data: &std::path::Path, options: ListenOptions) -> u16 {
    let acceptor = proxydb::tls_acceptor(&pki.server_cert, &pki.server_key, &pki.ca).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(proxydb::serve_tls(listener, acceptor, ProxyServer::new(data), options, std::future::pending()));
    port
}

fn loopback(port: u16) -> (std::net::IpAddr, u16) {
    (std::net::Ipv4Addr::LOCALHOST.into(), port)
}

#[tokio::test]
async fn a_client_that_never_speaks_tls_does_not_block_the_next_one() {
    let pki = make_pki();
    let data = tempfile::tempdir().unwrap();
    let port = listen(&pki, data.path(), ListenOptions { handshake_timeout: Duration::from_secs(30), ..Default::default() }).await;

    // Opens a socket and says nothing. Before phase R the accept loop sat
    // on this handshake, with no timeout, and nobody else got in.
    let _silent = TcpStream::connect(loopback(port)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let started = Instant::now();
    let client = tokio::time::timeout(Duration::from_secs(5), connect_mtls(loopback(port), &pki.client))
        .await
        .expect("the real client connects while the silent one is still waiting")
        .unwrap();
    let rs = client
        .execute_query(context::current(), "tenant".into(), "SELECT 1".into(), vec![])
        .await
        .expect("rpc call")
        .expect("query");
    assert_eq!(rs.rows.len(), 1);
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn a_handshake_that_takes_too_long_is_closed() {
    let pki = make_pki();
    let data = tempfile::tempdir().unwrap();
    let port = listen(&pki, data.path(), ListenOptions { handshake_timeout: Duration::from_millis(300), ..Default::default() }).await;

    let mut silent = TcpStream::connect(loopback(port)).await.unwrap();
    let mut buf = [0u8; 16];
    let closed = tokio::time::timeout(Duration::from_secs(5), silent.read(&mut buf))
        .await
        .expect("the server closes the socket after the handshake timeout");
    assert!(matches!(closed, Ok(0) | Err(_)), "expected the socket closed, got {closed:?}");
}

#[tokio::test]
async fn a_client_without_a_trusted_certificate_is_refused() {
    let pki = make_pki();
    let other = make_pki();
    let data = tempfile::tempdir().unwrap();
    let port = listen(&pki, data.path(), ListenOptions::default()).await;

    // Signed by another CA: the handshake fails, so the call does too.
    let refused = match connect_mtls(loopback(port), &TlsConfig { server_ca_path: pki.ca.clone(), ..clone(&other.client) }).await {
        Err(_) => true,
        Ok(client) => client
            .execute_query(context::current(), "tenant".into(), "SELECT 1".into(), vec![])
            .await
            .is_err(),
    };
    assert!(refused);

    // And the listener still serves a trusted client afterwards.
    let client = connect_mtls(loopback(port), &pki.client).await.unwrap();
    client
        .execute_query(context::current(), "tenant".into(), "SELECT 1".into(), vec![])
        .await
        .expect("rpc call")
        .expect("query");
}

fn clone(c: &TlsConfig) -> TlsConfig {
    TlsConfig {
        client_cert_path: c.client_cert_path.clone(),
        client_key_path: c.client_key_path.clone(),
        server_ca_path: c.server_ca_path.clone(),
        server_name: c.server_name.clone(),
    }
}
