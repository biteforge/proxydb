use futures::prelude::*;
use proxydb::{DatabaseProxy, DatabaseProxyClient, ProxyServer};
use tarpc::client;
use tarpc::server::{self, Channel};

// Spins up a real ProxyServer against an isolated temp data directory,
// connected to a client over an in-process channel (no network/TLS needed).
// The TempDir must be kept alive for the duration of the test — its Drop
// deletes the directory.
pub async fn spawn_test_server() -> (DatabaseProxyClient, tempfile::TempDir) {
    let (client, _proxy, data_dir) = spawn_test_server_with_handle().await;
    (client, data_dir)
}

// Same as spawn_test_server, but also returns the ProxyServer handle
// directly — needed by tests that drive server-internal behavior (e.g. the
// idle-transaction eviction sweep) that isn't reachable through the RPC
// surface alone.
pub async fn spawn_test_server_with_handle() -> (DatabaseProxyClient, ProxyServer, tempfile::TempDir)
{
    spawn_test_server_with(|_| {}).await
}

// The same, with settings changed from the environment's.
#[allow(dead_code)]
pub async fn spawn_test_server_with(
    tune: impl FnOnce(&mut proxydb::Tuning),
) -> (DatabaseProxyClient, ProxyServer, tempfile::TempDir) {
    let data_dir = tempfile::tempdir().expect("create temp data dir");
    let mut tuning = proxydb::Tuning::from_env().expect("PROXYDB_* settings");
    tune(&mut tuning);
    let proxy = ProxyServer::new(data_dir.path()).with_tuning(&tuning);

    let (client_transport, server_transport) = tarpc::transport::channel::unbounded();

    // The same serving path the real server uses, so the tests see what
    // production does (they used to spawn every request here, which hid the
    // one-request-at-a-time deadlock the server binary had).
    let channel = server::BaseChannel::with_defaults(server_transport);
    tokio::spawn(proxydb::serve_connection(channel, proxy.clone()));

    let client = DatabaseProxyClient::new(client::Config::default(), client_transport).spawn();
    (client, proxy, data_dir)
}
