use futures::prelude::*;
use proxydb::{DatabaseProxy, DatabaseProxyClient};
use tarpc::server::{self, Channel};
use tarpc::client;

// Spins up a real ProxyServer against an isolated temp data directory,
// connected to a client over an in-process channel (no network/TLS needed).
// The TempDir must be kept alive for the duration of the test — its Drop
// deletes the directory.
pub async fn spawn_test_server() -> (DatabaseProxyClient, tempfile::TempDir) {
    let data_dir = tempfile::tempdir().expect("create temp data dir");
    let proxy = proxydb::ProxyServer::new(data_dir.path());

    let (client_transport, server_transport) = tarpc::transport::channel::unbounded();

    let channel = server::BaseChannel::with_defaults(server_transport);
    tokio::spawn(
        channel
            .execute(proxy.serve())
            .for_each(|response| async move {
                tokio::spawn(response);
            }),
    );

    let client = DatabaseProxyClient::new(client::Config::default(), client_transport).spawn();
    (client, data_dir)
}
