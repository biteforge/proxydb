// A caller that may write only some tables (works-storefront
// docs/plan/web-builder-to-nine.md N7.1), through the RPC surface, on SQLite.

use std::time::Duration;

use proxydb::{AccessPolicy, DatabaseProxyClient, ProxyServer, WriteLimits};
use tarpc::{client, context, server};

const SHOP: &str = "spiffe://worksh.io/works-storefront";
const SERVER: &str = "spiffe://worksh.io/works-server";

fn ctx() -> context::Context {
    let mut c = context::current();
    c.deadline = std::time::Instant::now() + Duration::from_secs(30);
    c
}

fn connect(server: ProxyServer) -> DatabaseProxyClient {
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server));
    DatabaseProxyClient::new(client::Config::default(), ct).spawn()
}

fn servers(mode: &str) -> (tempfile::TempDir, DatabaseProxyClient, DatabaseProxyClient) {
    let dir = tempfile::tempdir().unwrap();
    let policy = AccessPolicy {
        write_limits: WriteLimits::parse(&format!("{SHOP}=txn_orders,bld_poll_*"), mode).unwrap(),
        ..Default::default()
    };
    let server = ProxyServer::new(dir.path()).with_access_policy(policy);
    let shop = connect(server.for_caller(Some(SHOP.into())));
    let full = connect(server.for_caller(Some(SERVER.into())));
    (dir, shop, full)
}

#[tokio::test]
async fn the_shop_writes_its_tables_and_nothing_else() {
    let (_dir, shop, server) = servers("");
    let t = "t_shop".to_string();
    server.provision_tenant(ctx(), t.clone()).await.unwrap().unwrap();
    server
        .execute_script(ctx(), t.clone(), "CREATE TABLE txn_orders (id TEXT); CREATE TABLE bld_poll_votes (id TEXT); CREATE TABLE stf_staff (id TEXT, role TEXT); INSERT INTO stf_staff VALUES ('s1', 'cashier');".into())
        .await
        .unwrap()
        .unwrap();

    // Its own tables, alone and in a transaction.
    shop.execute(ctx(), t.clone(), "INSERT INTO txn_orders VALUES ('o1')".into(), vec![]).await.unwrap().unwrap();
    let tx = shop.begin_transaction(ctx(), t.clone()).await.unwrap().unwrap();
    shop.tx_execute(ctx(), tx.clone(), "INSERT INTO bld_poll_votes VALUES ('v1')".into(), vec![]).await.unwrap().unwrap();
    let refused = shop.tx_execute(ctx(), tx.clone(), "UPDATE stf_staff SET role = 'owner'".into(), vec![]).await.unwrap().unwrap_err();
    assert!(refused.starts_with(proxydb::ERR_FORBIDDEN) && refused.contains("stf_staff"), "{refused}");
    shop.rollback_transaction(ctx(), tx).await.unwrap().unwrap();

    // Reads are not limited.
    let rows = shop.execute_query(ctx(), t.clone(), "SELECT role FROM stf_staff".into(), vec![]).await.unwrap().unwrap().rows;
    assert_eq!(rows.len(), 1);

    // Every way a write could ride.
    let attempts: Vec<Result<(), String>> = vec![
        shop.execute(ctx(), t.clone(), "UPDATE stf_staff SET role = 'owner'".into(), vec![]).await.unwrap().map(|_| ()),
        shop.execute_query(ctx(), t.clone(), "DELETE FROM stf_staff RETURNING id".into(), vec![]).await.unwrap().map(|_| ()),
        shop.execute_query(ctx(), t.clone(), "WITH x AS (SELECT 1) UPDATE stf_staff SET role = 'owner'".into(), vec![]).await.unwrap().map(|_| ()),
        shop.execute_batch(ctx(), t.clone(), vec![("INSERT INTO txn_orders VALUES ('o2')".into(), vec![]), ("DELETE FROM stf_staff".into(), vec![])])
            .await
            .unwrap()
            .map(|_| ()),
        shop.execute(ctx(), t.clone(), "DROP TABLE txn_orders".into(), vec![]).await.unwrap().map(|_| ()),
        shop.execute_script(ctx(), t.clone(), "DELETE FROM stf_staff".into()).await.unwrap(),
        shop.provision_tenant(ctx(), "t_other".into()).await.unwrap(),
    ];
    for (i, a) in attempts.into_iter().enumerate() {
        let e = a.expect_err(&format!("attempt {i} went through"));
        assert!(e.starts_with(proxydb::ERR_FORBIDDEN), "attempt {i}: {e}");
    }
    let rows = server.execute_query(ctx(), t.clone(), "SELECT role FROM stf_staff".into(), vec![]).await.unwrap().unwrap().rows;
    assert_eq!(rows.len(), 1, "staff untouched");
    let orders = server.execute_query(ctx(), t.clone(), "SELECT id FROM txn_orders".into(), vec![]).await.unwrap().unwrap().rows;
    assert_eq!(orders.len(), 1, "the refused batch wrote nothing");

    // Anyone not on the list is not limited.
    server.execute(ctx(), t.clone(), "UPDATE stf_staff SET role = 'owner'".into(), vec![]).await.unwrap().unwrap();
}

#[tokio::test]
async fn report_mode_lets_it_through() {
    let (_dir, shop, server) = servers("report");
    let t = "t_report".to_string();
    server.provision_tenant(ctx(), t.clone()).await.unwrap().unwrap();
    server.execute_script(ctx(), t.clone(), "CREATE TABLE stf_staff (id TEXT)".into()).await.unwrap().unwrap();
    shop.execute(ctx(), t.clone(), "INSERT INTO stf_staff VALUES ('x')".into(), vec![]).await.unwrap().unwrap();
}
