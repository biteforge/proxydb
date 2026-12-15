// Opens copies of real tenant files with this build's SQLite engine and runs
// `PRAGMA integrity_check` on each (lean-runtime L3's gate for the engine
// swap). Point it at a directory of COPIES, never at a live data directory:
//
//   PROXYDB_INTEGRITY_DIR=/tmp/copies cargo test --test integrity -- --ignored --nocapture

use proxydb::{DatabaseProxyClient, ProxyServer, ProxyValue};
use tarpc::{client, context, server};

#[tokio::test]
#[ignore = "needs PROXYDB_INTEGRITY_DIR, a directory of copied tenant files"]
async fn every_copied_tenant_file_passes_integrity_check() {
    let dir = std::env::var("PROXYDB_INTEGRITY_DIR").expect("PROXYDB_INTEGRITY_DIR");
    let proxy = ProxyServer::new(&dir);
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), proxy));
    let c = DatabaseProxyClient::new(client::Config::default(), ct).spawn();
    let mut checked = 0;
    for f in std::fs::read_dir(&dir).unwrap().flatten() {
        let name = f.file_name().to_string_lossy().to_string();
        let Some(tenant) = name.strip_suffix(".db") else { continue };
        let mut ctx = context::current();
        ctx.deadline = std::time::Instant::now() + std::time::Duration::from_secs(300);
        let rs = c.execute_query(ctx, tenant.into(), "PRAGMA integrity_check".into(), vec![]).await.unwrap().unwrap();
        let tables = c
            .execute_query(context::current(), tenant.into(), "SELECT count(*) FROM sqlite_master".into(), vec![])
            .await
            .unwrap()
            .unwrap();
        println!("{tenant}: {:?}, {:?} schema objects", rs.rows, tables.rows[0][0]);
        assert_eq!(rs.rows, vec![vec![ProxyValue::Text("ok".into())]], "{tenant}");
        checked += 1;
    }
    assert!(checked > 0, "no .db files in {dir}");
}
