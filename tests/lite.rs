// The lite build (lean-runtime D8: `--no-default-features --features
// server`): SQLite only. The Postgres-only methods stay in the RPC
// trait, whose order is the wire format, and refuse with ERR_VALIDATION.
#![cfg(not(feature = "postgres"))]

use proxydb::{AccessPolicy, DatabaseProxyClient, MaintenanceRequest, ProxyServer, TargetSchema};
use tarpc::{client, context, server};

fn connect(server: ProxyServer) -> DatabaseProxyClient {
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server));
    DatabaseProxyClient::new(client::Config::default(), ct).spawn()
}

#[tokio::test]
async fn the_lite_build_serves_sqlite_and_refuses_postgres_only_calls() {
    let dir = tempfile::tempdir().unwrap();
    let policy = AccessPolicy { admin_clients: vec!["admin".into()], ..Default::default() };
    let server = ProxyServer::new(dir.path()).with_access_policy(policy);
    let c = connect(server.for_caller(Some("service".into())));
    let admin = connect(server.for_caller(Some("admin".into())));
    let ctx = context::current;

    c.provision_tenant(ctx(), "t".into()).await.unwrap().expect("provisioning is a no-op");
    c.execute_script(ctx(), "t".into(), "CREATE TABLE n (v INTEGER); INSERT INTO n VALUES (1)".into()).await.unwrap().unwrap();
    assert_eq!(c.tenant_info(ctx(), "t".into()).await.unwrap().unwrap().dialect, "sqlite");

    let req = MaintenanceRequest { mode: "read_only".into(), starts_at_ms: None, ends_at_ms: None, reason: "r".into(), actor: "a".into() };
    let refusals = [
        admin.set_maintenance(ctx(), "t".into(), req).await.unwrap().unwrap_err(),
        admin.clear_maintenance(ctx(), "t".into(), "a".into()).await.unwrap().unwrap_err(),
        admin.engine_preflight(ctx(), "t".into(), "postgres".into(), TargetSchema { version: 1, tables: String::new(), views: String::new(), triggers: String::new() }).await.unwrap().unwrap_err(),
        admin.engine_job(ctx(), "mv_x".into()).await.unwrap().unwrap_err(),
    ];
    for e in refusals {
        assert!(e.starts_with(proxydb::ERR_VALIDATION), "{e}");
    }
}
