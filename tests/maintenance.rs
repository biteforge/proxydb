// Per-tenant maintenance, caller identity and the registry backfill
// (docs/plan/postgres.md §8a, §8b, Phase 4), against a real Postgres:
//   PROXYDB_TEST_PG_URL=… cargo test --features pg-tests --test maintenance
#![cfg(feature = "pg-tests")]

use std::time::Duration;

use proxydb::{
    AccessPolicy, DatabaseProxyClient, MaintenanceRequest, PgSettings, ProxyServer, ProxyValue, ReadRouting,
    UnknownTenant,
};
use tarpc::{client, context, server};

const ADMIN: &str = "spiffe://worksh.io/works-admin";
const SERVICE: &str = "spiffe://worksh.io/works-server";
const CONTROL_PLANE: &str = "works-main-db";

fn admin_url() -> String {
    std::env::var("PROXYDB_TEST_PG_URL").expect("PROXYDB_TEST_PG_URL")
}

async fn admin_pg(db: Option<&str>) -> tokio_postgres::Client {
    let url = match db {
        Some(d) => format!("{}/{d}", admin_url().rsplit_once('/').unwrap().0),
        None => admin_url(),
    };
    let (c, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    c
}

fn ctx() -> context::Context {
    let mut c = context::current();
    c.deadline = std::time::Instant::now() + Duration::from_secs(60);
    c
}

struct Harness {
    service: DatabaseProxyClient,
    admin: DatabaseProxyClient,
    db: String,
    dir: tempfile::TempDir,
}

fn connect(server: ProxyServer) -> DatabaseProxyClient {
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server));
    DatabaseProxyClient::new(client::Config::default(), ct).spawn()
}

// One server, two connections: an ordinary service and works-admin, told
// apart by caller identity as main.rs does from the client certificate.
// `existing` SQLite tenants get a file before the server starts.
async fn harness_with(unknown: UnknownTenant, existing: &[&str]) -> Harness {
    let db = format!("pxm_{}", uuid::Uuid::new_v4().simple());
    admin_pg(None)
        .await
        .batch_execute(&format!("CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C'"))
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    for t in existing {
        std::fs::write(dir.path().join(format!("{t}.db")), b"").unwrap();
    }
    let settings = PgSettings {
        primary_url: format!("{}/{db}", admin_url().rsplit_once('/').unwrap().0),
        write_pool_max: 4,
        tenant_concurrency: 4,
        statement_timeout_ms: 30_000,
        idle_in_transaction_timeout_ms: 35_000,
        translate: false,
        replica_urls: vec![],
        read_pool_max: 2,
        max_replica_lag_ms: 2000,
        read_routing: ReadRouting::Fenced,
        replica_read_timeout_ms: 2000,
    };
    let policy = AccessPolicy { admin_clients: vec![ADMIN.into()], control_plane_tenant: CONTROL_PLANE.into(), ..Default::default() };
    let server = ProxyServer::with_postgres(dir.path(), settings, unknown).await.unwrap().with_access_policy(policy);
    Harness {
        service: connect(server.for_caller(Some(SERVICE.into()))),
        admin: connect(server.for_caller(Some(ADMIN.into()))),
        db,
        dir,
    }
}

async fn harness() -> Harness {
    harness_with(UnknownTenant::Refuse, &[]).await
}

impl Harness {
    async fn tenant(&self, prefix: &str) -> String {
        let t = format!("{prefix}_{}", uuid::Uuid::new_v4().simple());
        self.service.provision_tenant(ctx(), t.clone()).await.unwrap().unwrap();
        self.service.execute_script(ctx(), t.clone(), "CREATE TABLE n (v bigint)".into()).await.unwrap().unwrap();
        t
    }

    async fn window(&self, t: &str, mode: &str, starts_at_ms: Option<i64>, ends_at_ms: Option<i64>) -> Result<(), String> {
        let req = MaintenanceRequest {
            mode: mode.into(),
            starts_at_ms,
            ends_at_ms,
            reason: "moving to postgres".into(),
            actor: "op_1".into(),
        };
        self.admin.set_maintenance(ctx(), t.into(), req).await.unwrap()
    }

    async fn write(&self, t: &str) -> Result<u64, String> {
        self.service.execute(ctx(), t.into(), "INSERT INTO n VALUES (1)".into(), vec![]).await.unwrap().map(|r| r.rows_affected)
    }

    async fn read(&self, t: &str) -> Result<Vec<Vec<ProxyValue>>, String> {
        self.service.execute_query(ctx(), t.into(), "SELECT count(*) FROM n".into(), vec![]).await.unwrap().map(|r| r.rows)
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
}

fn maintenance_body(err: &str) -> serde_json::Value {
    let body = err.strip_prefix(proxydb::ERR_TENANT_MAINTENANCE).unwrap_or_else(|| panic!("not a maintenance error: {err}"));
    serde_json::from_str(body).unwrap()
}

#[tokio::test]
async fn read_only_refuses_writes_and_answers_reads() {
    let h = harness().await;
    let t = h.tenant("ro").await;
    h.write(&t).await.unwrap();
    let ends = now_ms() + 30 * 60_000;
    h.window(&t, "read_only", None, Some(ends)).await.unwrap();

    let err = h.write(&t).await.unwrap_err();
    let body = maintenance_body(&err);
    assert_eq!((body["mode"].as_str(), body["ends_at_ms"].as_i64()), (Some("read_only"), Some(ends)));
    assert!(h.service.begin_transaction(ctx(), t.clone()).await.unwrap().unwrap_err().starts_with(proxydb::ERR_TENANT_MAINTENANCE));
    assert!(h
        .service
        .execute_script(ctx(), t.clone(), "CREATE TABLE z (v int)".into())
        .await
        .unwrap()
        .unwrap_err()
        .starts_with(proxydb::ERR_TENANT_MAINTENANCE));
    // A write disguised as a query is a write.
    assert!(h
        .service
        .execute_query(ctx(), t.clone(), "INSERT INTO n VALUES (2) RETURNING v".into(), vec![])
        .await
        .unwrap()
        .unwrap_err()
        .starts_with(proxydb::ERR_TENANT_MAINTENANCE));
    // Reads still work.
    assert_eq!(h.read(&t).await.unwrap(), vec![vec![ProxyValue::Integer(1)]]);

    let status = h.service.tenant_status(ctx(), t.clone()).await.unwrap().unwrap();
    assert_eq!(status.maintenance.as_ref().map(|m| m.mode.as_str()), Some("read_only"));

    // Lifted, writes work again.
    h.admin.clear_maintenance(ctx(), t.clone(), "op_1".into()).await.unwrap().unwrap();
    h.write(&t).await.unwrap();
}

#[tokio::test]
async fn offline_refuses_reads_too() {
    let h = harness().await;
    let t = h.tenant("off").await;
    h.window(&t, "offline", None, None).await.unwrap();
    let body = maintenance_body(&h.read(&t).await.unwrap_err());
    assert_eq!(body["mode"], "offline");
    assert!(body["ends_at_ms"].is_null());
}

#[tokio::test]
async fn an_announced_window_is_not_enforced_until_it_starts() {
    let h = harness().await;
    let t = h.tenant("soon").await;
    let starts = now_ms() + 1500;
    h.window(&t, "read_only", Some(starts), Some(starts + 60_000)).await.unwrap();
    // Announced: visible, not enforced.
    let status = h.service.tenant_status(ctx(), t.clone()).await.unwrap().unwrap();
    assert_eq!(status.maintenance.unwrap().starts_at_ms, starts);
    h.write(&t).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1700)).await;
    assert!(h.write(&t).await.unwrap_err().starts_with(proxydb::ERR_TENANT_MAINTENANCE));
}

#[tokio::test]
async fn windows_are_checked_before_they_are_stored() {
    let h = harness().await;
    let t = h.tenant("bad").await;
    assert!(h.window(&t, "closed", None, None).await.unwrap_err().starts_with(proxydb::ERR_VALIDATION));
    assert!(h.window(&t, "read_only", Some(now_ms() - 3_600_000), None).await.unwrap_err().contains("past"));
    assert!(h.window(&t, "read_only", None, Some(now_ms() - 1)).await.unwrap_err().contains("after"));
    let blank = MaintenanceRequest { mode: "read_only".into(), starts_at_ms: None, ends_at_ms: None, reason: " ".into(), actor: "op".into() };
    assert!(h.admin.set_maintenance(ctx(), t.clone(), blank).await.unwrap().unwrap_err().contains("reason"));
    // The control plane's window is a platform one, not a tenant's.
    assert!(h.window(CONTROL_PLANE, "read_only", None, None).await.unwrap_err().contains("control plane"));
}

#[tokio::test]
async fn a_tenant_being_moved_is_read_only_and_its_window_cannot_be_lifted() {
    let h = harness().await;
    let t = h.tenant("mv").await;
    h.window(&t, "read_only", None, None).await.unwrap();
    admin_pg(Some(&h.db))
        .await
        .execute("UPDATE proxydb.tenants SET state = 'migrating' WHERE tenant_id = $1", &[&t])
        .await
        .unwrap();
    // set_maintenance dropped the cached entry, so the next lookup reads the
    // state just written.
    let err = h.admin.clear_maintenance(ctx(), t.clone(), "op_1".into()).await.unwrap().unwrap_err();
    assert!(err.contains("being moved"), "{err}");
    assert!(h.write(&t).await.unwrap_err().starts_with(proxydb::ERR_TENANT_MAINTENANCE));
}

#[tokio::test]
async fn only_admin_callers_set_windows_and_they_reach_only_the_control_plane() {
    let h = harness().await;
    let t = h.tenant("acl").await;
    let req = MaintenanceRequest { mode: "read_only".into(), starts_at_ms: None, ends_at_ms: None, reason: "x".into(), actor: "x".into() };
    let err = h.service.set_maintenance(ctx(), t.clone(), req).await.unwrap().unwrap_err();
    assert!(err.starts_with(proxydb::ERR_FORBIDDEN), "{err}");
    assert!(h.service.clear_maintenance(ctx(), t.clone(), "x".into()).await.unwrap().unwrap_err().starts_with(proxydb::ERR_FORBIDDEN));
    // works-admin's certificate does not open a tenant's books.
    let err = h.admin.execute_query(ctx(), t, "SELECT count(*) FROM n".into(), vec![]).await.unwrap().unwrap_err();
    assert!(err.starts_with(proxydb::ERR_FORBIDDEN), "{err}");
    // But it reaches the control plane.
    h.service.provision_tenant(ctx(), CONTROL_PLANE.into()).await.unwrap().unwrap();
    h.admin.execute_query(ctx(), CONTROL_PLANE.into(), "SELECT 1".into(), vec![]).await.unwrap().unwrap();
}

#[tokio::test]
async fn existing_sqlite_files_are_recorded_and_held_to_their_windows() {
    let h = harness_with(UnknownTenant::Sqlite, &[]).await;
    let t = format!("lite_{}", uuid::Uuid::new_v4().simple());
    // A SQLite tenant, created the old way: first use makes the file.
    h.service.execute_script(ctx(), t.clone(), "CREATE TABLE n (v INTEGER)".into()).await.unwrap().unwrap();
    // Provisioning an existing file records it as SQLite rather than moving it.
    h.service.provision_tenant(ctx(), t.clone()).await.unwrap().unwrap();
    assert_eq!(h.service.tenant_status(ctx(), t.clone()).await.unwrap().unwrap().backend, "sqlite");
    h.window(&t, "read_only", None, None).await.unwrap();
    assert!(h.write(&t).await.unwrap_err().starts_with(proxydb::ERR_TENANT_MAINTENANCE));
    assert_eq!(h.read(&t).await.unwrap(), vec![vec![ProxyValue::Integer(0)]]);
    drop(h.dir);
}

#[tokio::test]
async fn the_boot_backfill_records_every_sqlite_file() {
    let a = format!("old_{}", uuid::Uuid::new_v4().simple());
    let h = harness_with(UnknownTenant::Refuse, &[&a]).await;
    // With unknown tenants refused, an unrecorded file would be refused too;
    // the backfill at boot recorded it.
    let status = h.service.tenant_status(ctx(), a).await.unwrap().unwrap();
    assert_eq!((status.backend.as_str(), status.state.as_str()), ("sqlite", "active"));
}

// Lean-runtime L2 caches file-backed answers too. A tenant first seen
// without a row (so answered "sqlite") and then provisioned on Postgres
// must be routed to Postgres at once, not after the cache's 30 s.
#[tokio::test]
async fn a_cached_sqlite_answer_is_dropped_when_the_tenant_is_provisioned() {
    let h = harness_with(UnknownTenant::Sqlite, &[]).await;
    let t = format!("new_{}", uuid::Uuid::new_v4().simple());
    assert_eq!(h.service.tenant_status(ctx(), t.clone()).await.unwrap().unwrap().backend, "sqlite");
    h.service.provision_tenant(ctx(), t.clone()).await.unwrap().unwrap();
    assert_eq!(h.service.tenant_status(ctx(), t.clone()).await.unwrap().unwrap().backend, "postgres");

    // And a cached SQLite tenant's new window applies at once.
    let s = format!("file_{}", uuid::Uuid::new_v4().simple());
    h.service.execute_script(ctx(), s.clone(), "CREATE TABLE n (v INTEGER)".into()).await.unwrap().unwrap();
    assert_eq!(h.read(&s).await.unwrap(), vec![vec![ProxyValue::Integer(0)]]);
    h.service.provision_tenant(ctx(), s.clone()).await.unwrap().unwrap();
    h.window(&s, "read_only", None, None).await.unwrap();
    assert!(h.write(&s).await.unwrap_err().starts_with(proxydb::ERR_TENANT_MAINTENANCE));
}
