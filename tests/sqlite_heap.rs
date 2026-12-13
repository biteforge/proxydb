// Lean-runtime L1: PROXYDB_SQLITE_HEAP_MB holds SQLite's own memory near the
// limit however many tenants are read, where without it each connection's
// page cache grows to its own cache_size. The limit is process-wide, so this
// test has its own binary.

use std::time::{Duration, Instant};

use proxydb::{DatabaseProxyClient, ProxyServer, ProxyValue, Tuning};
use tarpc::{client, context, server};

fn ctx() -> context::Context {
    let mut c = context::current();
    c.deadline = Instant::now() + Duration::from_secs(60);
    c
}

// 20 tenants of about 2.5 MB each, every page read once.
async fn fill_and_read(client: &DatabaseProxyClient) {
    for i in 0..20 {
        let t = format!("heap_{i}");
        client
            .execute_script(
                ctx(),
                t.clone(),
                "CREATE TABLE x (v TEXT);
                 WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < 2000)
                 INSERT INTO x SELECT hex(randomblob(600)) FROM r;"
                    .into(),
            )
            .await
            .unwrap()
            .unwrap();
        let rs = client.execute_query(ctx(), t, "SELECT count(*), sum(length(v)) FROM x".into(), vec![]).await.unwrap().unwrap();
        assert_eq!(rs.rows[0][0], ProxyValue::Integer(2000));
    }
}

#[tokio::test]
async fn the_heap_limit_keeps_sqlite_memory_near_it_across_tenants() {
    let dir = tempfile::tempdir().unwrap();
    let mut t = Tuning::for_profile(proxydb::Profile::Standard);
    t.sqlite.cache_kb = 20_000; // each connection alone may cache all of its 2.5 MB
    let proxy = ProxyServer::new(dir.path()).with_tuning(&t);
    proxydb::set_sqlite_heap_limit(8 << 20).await.unwrap();
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), proxy.clone()));
    let client = DatabaseProxyClient::new(client::Config::default(), ct).spawn();

    fill_and_read(&client).await;
    let (now, _) = proxy.sqlite_memory_bytes();
    assert_eq!(proxy.cached_tenant_count(), 20, "every tenant is still open");
    // Without the limit this is about 50 MB (20 tenants × 2.5 MB cached).
    assert!(now < 16 << 20, "SQLite holds {} MiB under an 8 MiB soft limit", now >> 20);
}
