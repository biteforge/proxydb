// Snapshots of SQLite tenants for backup (works-storefront
// docs/plan/web-builder-to-nine.md N0.2): taken by proxydb itself, whole, and
// only for tenants that changed.

use std::time::Duration;

use proxydb::{DatabaseProxyClient, ProxyServer, ProxyValue};
use tarpc::{client, context, server};

fn ctx() -> context::Context {
    let mut c = context::current();
    c.deadline = std::time::Instant::now() + Duration::from_secs(30);
    c
}

#[tokio::test]
async fn changed_tenants_are_copied_whole_and_unchanged_ones_skipped() {
    let data = tempfile::tempdir().unwrap();
    let snaps = tempfile::tempdir().unwrap();
    let proxy = ProxyServer::new(data.path());
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), proxy.clone()));
    let c = DatabaseProxyClient::new(client::Config::default(), ct).spawn();

    for t in ["t_a", "t_b"] {
        c.provision_tenant(ctx(), t.into()).await.unwrap().unwrap();
        c.execute_script(ctx(), t.into(), "CREATE TABLE n (v INTEGER); INSERT INTO n VALUES (1), (2), (3);".into()).await.unwrap().unwrap();
    }
    let (copied, unchanged, failed) = proxy.snapshot_sqlite(snaps.path()).await;
    assert_eq!((copied, unchanged, failed.len()), (2, 0, 0), "{failed:?}");

    // Nothing written: nothing copied. Mtimes have one-second resolution on
    // some filesystems, so the next write waits past it.
    let (copied, unchanged, _) = proxy.snapshot_sqlite(snaps.path()).await;
    assert_eq!((copied, unchanged), (0, 2));
    tokio::time::sleep(Duration::from_millis(1100)).await;
    c.execute(ctx(), "t_a".into(), "INSERT INTO n VALUES (4)".into(), vec![]).await.unwrap().unwrap();
    let (copied, unchanged, _) = proxy.snapshot_sqlite(snaps.path()).await;
    assert_eq!((copied, unchanged), (1, 1), "only the tenant that was written");

    // The copy is a database of its own, with every row, and nothing half-written is left.
    let restored = tempfile::tempdir().unwrap();
    std::fs::copy(snaps.path().join("t_a.db"), restored.path().join("t_a.db")).unwrap();
    let other = ProxyServer::new(restored.path());
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), other));
    let r = DatabaseProxyClient::new(client::Config::default(), ct).spawn();
    let rows = r.execute_query(ctx(), "t_a".into(), "SELECT count(*) FROM n".into(), vec![]).await.unwrap().unwrap().rows;
    assert_eq!(rows[0][0], ProxyValue::Integer(4));
    assert!(std::fs::read_dir(snaps.path()).unwrap().flatten().all(|f| !f.file_name().to_string_lossy().ends_with(".part")));
}
