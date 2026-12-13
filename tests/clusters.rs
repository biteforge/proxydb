// Several Postgres clusters (lean-runtime L6, §7, D11): placement of new
// tenants, routing to the right cluster, and moves between clusters.
//   PROXYDB_TEST_PG_URL=… cargo test --features pg-tests --test clusters
// Each "cluster" here is its own database on the test server.
#![cfg(feature = "pg-tests")]

use std::time::Duration;

use proxydb::{
    AccessPolicy, ClusterSpec, DatabaseProxyClient, PgSettings, Placement, ProxyServer, ProxyValue, ReadRouting, TargetSchema,
    UnknownTenant,
};
use tarpc::{client, context, server};

const ADMIN: &str = "spiffe://worksh.io/works-admin";
const SERVICE: &str = "spiffe://worksh.io/works-server";

fn base_url() -> String {
    std::env::var("PROXYDB_TEST_PG_URL").expect("PROXYDB_TEST_PG_URL")
}

fn db_url(db: &str) -> String {
    format!("{}/{db}", base_url().rsplit_once('/').unwrap().0)
}

async fn pg(url: &str) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(url, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    c
}

async fn fresh_db() -> String {
    let db = format!("pxc_{}", uuid::Uuid::new_v4().simple());
    pg(&base_url())
        .await
        .batch_execute(&format!("CREATE DATABASE {db} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C'"))
        .await
        .unwrap();
    db
}

fn ctx() -> context::Context {
    let mut c = context::current();
    c.deadline = std::time::Instant::now() + Duration::from_secs(120);
    c
}

fn settings(db: &str) -> PgSettings {
    PgSettings {
        primary_url: db_url(db),
        write_pool_max: 4,
        tenant_concurrency: 4,
        statement_timeout_ms: 60_000,
        idle_in_transaction_timeout_ms: 65_000,
        translate: true,
        replica_urls: vec![],
        read_pool_max: 2,
        max_replica_lag_ms: 2000,
        read_routing: ReadRouting::Fenced,
        replica_read_timeout_ms: 2000,
    }
}

fn connect(server: ProxyServer) -> DatabaseProxyClient {
    let (ct, st) = tarpc::transport::channel::unbounded();
    tokio::spawn(proxydb::serve_connection(server::BaseChannel::with_defaults(st), server));
    DatabaseProxyClient::new(client::Config::default(), ct).spawn()
}

struct Harness {
    service: DatabaseProxyClient,
    admin: DatabaseProxyClient,
    main: String,
    b: String,
    _dir: tempfile::TempDir,
}

// The registry on `main`; cluster `b` on its own database. `with_b` false
// starts a proxydb that doesn't know `b`.
async fn start(main: &str, b: &str, dir: &std::path::Path, place: Placement, with_b: bool) -> (DatabaseProxyClient, DatabaseProxyClient) {
    let policy = AccessPolicy { admin_clients: vec![ADMIN.into()], control_plane_tenant: "works-main-db".into(), ..Default::default() };
    let clusters = if with_b { vec![ClusterSpec { name: "b".into(), primary_url: db_url(b), replica_urls: vec![] }] } else { vec![] };
    let server = ProxyServer::with_postgres(dir, settings(main), UnknownTenant::Refuse)
        .await
        .unwrap()
        .with_pg_clusters(&settings(main), clusters, place)
        .await
        .unwrap()
        .with_access_policy(policy);
    (connect(server.for_caller(Some(SERVICE.into()))), connect(server.for_caller(Some(ADMIN.into()))))
}

async fn harness(place: Placement) -> Harness {
    let (main, b) = (fresh_db().await, fresh_db().await);
    let dir = tempfile::tempdir().unwrap();
    let (service, admin) = start(&main, &b, dir.path(), place, true).await;
    Harness { service, admin, main, b, _dir: dir }
}

impl Harness {
    async fn provision(&self) -> String {
        let t = format!("c{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        self.service.provision_tenant(ctx(), t.clone()).await.unwrap().unwrap();
        t
    }
    async fn script(&self, t: &str, sql: &str) {
        self.service.execute_script(ctx(), t.into(), sql.into()).await.unwrap().expect(sql);
    }
    async fn query(&self, t: &str, sql: &str) -> Vec<Vec<ProxyValue>> {
        self.service.execute_query(ctx(), t.into(), sql.into(), vec![]).await.unwrap().expect(sql).rows
    }
    // The cluster the registry names, and the databases holding its schema.
    async fn home(&self, t: &str) -> (String, bool, bool) {
        let row = pg(&db_url(&self.main))
            .await
            .query_one("SELECT cluster, schema_name FROM proxydb.tenants WHERE tenant_id = $1", &[&t])
            .await
            .unwrap();
        let (cluster, schema): (String, String) = (row.get(0), row.get(1));
        let has = |db: String| {
            let schema = schema.clone();
            async move {
                pg(&db_url(&db))
                    .await
                    .query_opt("SELECT 1 FROM information_schema.schemata WHERE schema_name = $1", &[&schema])
                    .await
                    .unwrap()
                    .is_some()
            }
        };
        (cluster, has(self.main.clone()).await, has(self.b.clone()).await)
    }
    async fn wait_for(&self, job: &str) -> proxydb::EngineJob {
        for _ in 0..600 {
            let j = self.admin.engine_job(ctx(), job.into()).await.unwrap().unwrap();
            if j.state != "running" {
                return j;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("the move never finished");
    }
}

const TABLES: &str = "
CREATE TABLE schema_migrations (version bigint PRIMARY KEY);
CREATE TABLE items (id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, name text NOT NULL, qty numeric(15,5),
                    doubled bigint GENERATED ALWAYS AS (id * 2) STORED);
CREATE TABLE notes (body text);";

fn target() -> TargetSchema {
    TargetSchema {
        version: 3,
        tables: TABLES.into(),
        views: "CREATE VIEW item_names AS SELECT name FROM items;".into(),
        triggers: "".into(),
    }
}

async fn fill(h: &Harness, t: &str) {
    h.script(t, &format!("{TABLES} INSERT INTO schema_migrations VALUES (3); CREATE VIEW item_names AS SELECT name FROM items;")).await;
    h.script(t, "INSERT INTO items (name, qty) SELECT 'item ' || g, g / 3.0 FROM generate_series(1, 2500) g; INSERT INTO notes VALUES ('kopi'), (NULL);").await;
}

#[tokio::test]
async fn new_tenants_go_to_the_cluster_with_the_fewest() {
    let h = harness(Placement::Fewest).await;
    // A tie goes to default; then each goes where there are fewer.
    let mut on = Vec::new();
    for _ in 0..4 {
        let t = h.provision().await;
        on.push(h.home(&t).await);
    }
    assert_eq!(
        on,
        vec![
            ("default".into(), true, false),
            ("b".into(), false, true),
            ("default".into(), true, false),
            ("b".into(), false, true),
        ]
    );
}

#[tokio::test]
async fn a_pinned_cluster_takes_every_new_tenant() {
    let h = harness(Placement::Pinned("b".into())).await;
    for _ in 0..2 {
        let t = h.provision().await;
        assert_eq!(h.home(&t).await, ("b".into(), false, true));
    }
    // A pin must name a configured cluster.
    let dir = tempfile::tempdir().unwrap();
    let err = ProxyServer::with_postgres(dir.path(), settings(&h.main), UnknownTenant::Refuse)
        .await
        .unwrap()
        .with_pg_clusters(&settings(&h.main), vec![], Placement::Pinned("nowhere".into()))
        .await
        .err()
        .expect("refused");
    assert!(err.contains("nowhere"), "{err}");
}

#[tokio::test]
async fn a_tenant_on_another_cluster_is_served_from_it() {
    let h = harness(Placement::Pinned("b".into())).await;
    let t = h.provision().await;
    fill(&h, &t).await;
    assert_eq!(h.query(&t, "SELECT count(*) FROM items").await[0][0], ProxyValue::Integer(2500));
    // A transaction and a batch, on b.
    let tx = h.service.begin_transaction(ctx(), t.clone()).await.unwrap().unwrap();
    h.service.tx_execute(ctx(), tx.clone(), "INSERT INTO notes VALUES ('in a tx')".into(), vec![]).await.unwrap().unwrap();
    h.service.commit_transaction(ctx(), tx).await.unwrap().unwrap();
    h.service
        .execute_batch(ctx(), t.clone(), vec![("INSERT INTO notes VALUES (?)".into(), vec!["batched".into()])])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(h.query(&t, "SELECT count(*) FROM notes").await[0][0], ProxyValue::Integer(4));
    // The rows are in b's database, not the registry's.
    let schema: String = pg(&db_url(&h.main))
        .await
        .query_one("SELECT schema_name FROM proxydb.tenants WHERE tenant_id = $1", &[&t])
        .await
        .unwrap()
        .get(0);
    let n: i64 = pg(&db_url(&h.b)).await.query_one(&format!("SELECT count(*) FROM \"{schema}\".notes"), &[]).await.unwrap().get(0);
    assert_eq!(n, 4);

    // After a restart the registry still sends it to b; a proxydb without b
    // refuses it clearly rather than looking on the default cluster.
    let dir = tempfile::tempdir().unwrap();
    let (again, _) = start(&h.main, &h.b, dir.path(), Placement::Fewest, true).await;
    let rows = again.execute_query(ctx(), t.clone(), "SELECT count(*) FROM notes".into(), vec![]).await.unwrap().unwrap().rows;
    assert_eq!(rows[0][0], ProxyValue::Integer(4));
    let (blind, _) = start(&h.main, &h.b, dir.path(), Placement::Fewest, false).await;
    let err = blind.execute_query(ctx(), t, "SELECT 1".into(), vec![]).await.unwrap().unwrap_err();
    assert!(err.contains("cluster b is not configured"), "{err}");
}

#[tokio::test]
async fn a_tenant_moves_between_clusters_and_back() {
    let h = harness(Placement::Pinned("b".into())).await;
    let t = h.provision().await;
    fill(&h, &t).await;
    // A committed keyed batch: its key must follow the tenant.
    h.service
        .execute_batch_keyed(ctx(), t.clone(), vec![("INSERT INTO notes VALUES ('keyed')".into(), vec![])], "k-1".into())
        .await
        .unwrap()
        .unwrap();

    let pre = h.admin.engine_preflight(ctx(), t.clone(), "postgres:default".into(), target()).await.unwrap().unwrap();
    assert!(pre.report.blockers.is_empty(), "{:?}", pre.report.blockers);
    assert_eq!(pre.report.rows, 2500 + 3 + 1 + 1, "items, notes, schema_migrations, _proxydb_commits");
    assert_eq!(h.home(&t).await, ("b".into(), false, true), "a preflight changes nothing");

    // A write after the preflight makes it stale.
    h.script(&t, "INSERT INTO notes VALUES ('late')").await;
    let stale = h.admin.engine_migrate(ctx(), t.clone(), "postgres:default".into(), target(), pre.preflight_hash).await.unwrap();
    assert!(stale.unwrap_err().contains("preflight it again"));

    let pre = h.admin.engine_preflight(ctx(), t.clone(), "postgres:default".into(), target()).await.unwrap().unwrap();
    let job = h.admin.engine_migrate(ctx(), t.clone(), "postgres:default".into(), target(), pre.preflight_hash).await.unwrap().unwrap();
    let done = h.wait_for(&job).await;
    assert_eq!(done.state, "done", "{:?}", done.error);
    // On default now; the old schema stays on b for the way back.
    assert_eq!(h.home(&t).await, ("default".into(), true, true));
    let rows = h.query(&t, "SELECT count(*), sum(qty), sum(doubled)::int8 FROM items").await;
    assert_eq!(rows[0][0], ProxyValue::Integer(2500));
    assert_eq!(rows[0][2], ProxyValue::Integer(2 * 2500 * 2501 / 2), "the generated column is computed on the target");
    assert_eq!(h.query(&t, "SELECT count(*) FROM item_names").await[0][0], ProxyValue::Integer(2500), "views made");
    // The identity sequence carries on after the copied ids.
    h.script(&t, "INSERT INTO items (name) VALUES ('after the move')").await;
    assert_eq!(h.query(&t, "SELECT id FROM items WHERE name = 'after the move'").await[0][0], ProxyValue::Integer(2501));
    // The commit key came along.
    let status = h.service.commit_status(ctx(), t.clone(), "k-1".into()).await.unwrap().unwrap();
    assert!(matches!(status, proxydb::CommitStatus::Committed { .. }), "{status:?}");

    // And back to b, over the schema left there.
    let pre = h.admin.engine_preflight(ctx(), t.clone(), "postgres:b".into(), target()).await.unwrap().unwrap();
    let job = h.admin.engine_migrate(ctx(), t.clone(), "postgres:b".into(), target(), pre.preflight_hash).await.unwrap().unwrap();
    assert_eq!(h.wait_for(&job).await.state, "done");
    assert_eq!(h.home(&t).await.0, "b");
    assert_eq!(h.query(&t, "SELECT count(*) FROM items").await[0][0], ProxyValue::Integer(2501), "the row written on default came back");
}

#[tokio::test]
async fn a_move_with_a_blocker_leaves_the_tenant_where_it_was() {
    let h = harness(Placement::Pinned("b".into())).await;
    let t = h.provision().await;
    fill(&h, &t).await;
    // The target schema lacks a table the tenant has.
    let mut short = target();
    short.tables = TABLES.replace("CREATE TABLE notes (body text);", "");
    let pre = h.admin.engine_preflight(ctx(), t.clone(), "postgres:default".into(), short.clone()).await.unwrap().unwrap();
    assert!(pre.report.blockers.iter().any(|b| b.contains("notes")), "{:?}", pre.report.blockers);
    let job = h.admin.engine_migrate(ctx(), t.clone(), "postgres:default".into(), short, pre.preflight_hash).await.unwrap().unwrap();
    assert_eq!(h.wait_for(&job).await.state, "failed");
    assert_eq!(h.home(&t).await, ("b".into(), false, true), "nothing left on default");
    let status = h.service.tenant_status(ctx(), t.clone()).await.unwrap().unwrap();
    assert_eq!(status.state, "active", "unfrozen");
    h.script(&t, "INSERT INTO notes VALUES ('still writable')").await;
    // A wrong version is a blocker too, and a cluster nobody configured an error.
    let mut old = target();
    old.version = 2;
    let pre = h.admin.engine_preflight(ctx(), t.clone(), "postgres:default".into(), old).await.unwrap().unwrap();
    assert!(pre.report.blockers[0].contains("schema version 3"), "{:?}", pre.report.blockers);
    let err = h.admin.engine_preflight(ctx(), t.clone(), "postgres:mars".into(), target()).await.unwrap().unwrap_err();
    assert!(err.contains("mars"), "{err}");
}

// A restart mid-move: the job is interrupted, the half-made schema on the
// target goes, and the tenant is active where it was.
#[tokio::test]
async fn a_move_between_clusters_cut_by_a_restart_is_undone() {
    let h = harness(Placement::Pinned("b".into())).await;
    let t = h.provision().await;
    fill(&h, &t).await;
    let reg = pg(&db_url(&h.main)).await;
    let schema: String = reg.query_one("SELECT schema_name FROM proxydb.tenants WHERE tenant_id = $1", &[&t]).await.unwrap().get(0);
    // What a move dies leaving: the tenant frozen, a running job, and a
    // schema on the target.
    reg.batch_execute(&format!(
        "UPDATE proxydb.tenants SET state = 'migrating' WHERE tenant_id = '{t}';
         INSERT INTO proxydb.engine_migrations (job_id, tenant_id, target, state) VALUES ('mv_cut_{t}', '{t}', 'postgres:default', 'running');
         CREATE SCHEMA \"{schema}\" AUTHORIZATION \"{schema}\";"
    ))
    .await
    .unwrap();
    assert_eq!(h.home(&t).await, ("b".into(), true, true));
    let dir = tempfile::tempdir().unwrap();
    let (service, admin) = start(&h.main, &h.b, dir.path(), Placement::Fewest, true).await;
    let job = admin.engine_job(ctx(), format!("mv_cut_{t}")).await.unwrap().unwrap();
    assert_eq!(job.state, "interrupted");
    assert_eq!(h.home(&t).await, ("b".into(), false, true), "the target's schema went, the source's stayed");
    let status = service.tenant_status(ctx(), t.clone()).await.unwrap().unwrap();
    assert_eq!((status.backend.as_str(), status.state.as_str()), ("postgres", "active"));
    service.execute(ctx(), t, "INSERT INTO notes VALUES ('after the cut')".into(), vec![]).await.unwrap().unwrap();
}
